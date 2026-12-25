package com.exchange.history;

import java.io.BufferedInputStream;
import java.io.BufferedOutputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.List;

/**
 * 极简 PostgreSQL v3 线协议客户端（纯 JDK，无 JDBC 驱动依赖）。
 *
 * <p>只实现历史库需要的两件事：<b>简单查询（Simple Query，文本结果）</b>与
 * <b>明文/MD5 口令认证</b>。DDL 建表与只读查询都走这里，因此项目不需要新增
 * postgresql JDBC 依赖；外部工具（DBeaver 等）仍可用
 * {@code jdbc:postgresql://localhost:18812} 直连同一实例。</p>
 */
public final class PgWireClient implements AutoCloseable {

    /** 文本协议结果：列名 + 行（null 表示 SQL NULL）。 */
    public record ResultSet(List<String> columns, List<List<String>> rows) {

        public ResultSet {
            columns = List.copyOf(columns);
            rows = List.copyOf(rows);
        }

        public int rowCount() {
            return rows.size();
        }
    }

    private static final int PROTOCOL_VERSION = 196608;

    private final Socket socket;
    private final DataInputStream in;
    private final DataOutputStream out;

    private PgWireClient(Socket socket, DataInputStream in, DataOutputStream out) {
        this.socket = socket;
        this.in = in;
        this.out = out;
    }

    public static PgWireClient connect(QuestDbConfig config) {
        return connect(
                config.host(), config.pgPort(), config.user(), config.password(),
                config.database(), config.connectTimeoutMs());
    }

    public static PgWireClient connect(
            String host, int port, String user, String password, String database, int timeoutMs) {
        Socket socket = new Socket();
        try {
            socket.connect(new InetSocketAddress(host, port), timeoutMs);
            socket.setTcpNoDelay(true);
            socket.setSoTimeout(Math.max(timeoutMs, 10_000));
            DataInputStream in = new DataInputStream(new BufferedInputStream(socket.getInputStream()));
            DataOutputStream out = new DataOutputStream(new BufferedOutputStream(socket.getOutputStream()));
            writeStartup(out, user, database);
            authenticate(in, out, user, password);
            return new PgWireClient(socket, in, out);
        } catch (IOException e) {
            closeQuietly(socket);
            throw new QuestDbException(
                    "cannot connect to questdb pg wire " + host + ":" + port + " - " + e.getMessage(), e);
        }
    }

    /** 执行简单查询并返回文本结果（DDL 返回空结果集）。 */
    public ResultSet query(String sql) {
        try {
            sendSimpleQuery(sql);
            List<String> columns = List.of();
            List<List<String>> rows = new ArrayList<>();
            while (true) {
                int type = in.readUnsignedByte();
                int length = in.readInt();
                byte[] body = new byte[length - 4];
                in.readFully(body);
                switch (type) {
                    case 'T' -> columns = parseRowDescription(body);
                    case 'D' -> rows.add(parseDataRow(body));
                    case 'E' -> throw new QuestDbException(parseError(body));
                    case 'Z' -> {
                        return new ResultSet(columns, rows);
                    }
                    default -> {
                        // 'C' CommandComplete / 'N' Notice / 'S' ParameterStatus / 'I' EmptyQuery
                    }
                }
            }
        } catch (IOException e) {
            throw new QuestDbException("pg wire query failed: " + e.getMessage(), e);
        }
    }

    /** 执行 DDL/DML，忽略结果行。 */
    public void execute(String sql) {
        query(sql);
    }

    /** 转义 SQL 字符串字面量（QuestDB 遵循 SQL 标准：单引号写两次）。 */
    public static String literal(String value) {
        return "'" + value.replace("'", "''") + "'";
    }

    @Override
    public void close() {
        closeQuietly(socket);
    }

    private static void closeQuietly(Socket socket) {
        if (socket != null) {
            try {
                socket.close();
            } catch (IOException ignored) {
                // best effort
            }
        }
    }

    private static void writeStartup(DataOutputStream out, String user, String database)
            throws IOException {
        ByteArrayOutputStream buffer = new ByteArrayOutputStream();
        DataOutputStream payload = new DataOutputStream(buffer);
        payload.writeInt(PROTOCOL_VERSION);
        payload.write("user".getBytes(StandardCharsets.UTF_8));
        payload.write(0);
        payload.write(user.getBytes(StandardCharsets.UTF_8));
        payload.write(0);
        payload.write("database".getBytes(StandardCharsets.UTF_8));
        payload.write(0);
        payload.write(database.getBytes(StandardCharsets.UTF_8));
        payload.write(0);
        payload.write(0);
        byte[] body = buffer.toByteArray();
        out.writeInt(body.length + 4);
        out.write(body);
        out.flush();
    }

    private static void authenticate(
            DataInputStream in, DataOutputStream out, String user, String password) throws IOException {
        while (true) {
            int type = in.readUnsignedByte();
            int length = in.readInt();
            byte[] body = new byte[length - 4];
            in.readFully(body);
            switch (type) {
                case 'R' -> {
                    int code = readInt(body, 0);
                    switch (code) {
                        case 0 -> {
                            // AuthenticationOk
                        }
                        case 3 -> sendPassword(out, password);
                        case 5 -> sendMd5(out, user, password, body);
                        default -> throw new QuestDbException("unsupported authentication type: " + code);
                    }
                }
                case 'E' -> throw new QuestDbException(parseError(body));
                case 'Z' -> {
                    return;
                }
                default -> {
                    // ParameterStatus / BackendKeyData / NoticeResponse
                }
            }
        }
    }

    private static void sendPassword(DataOutputStream out, String password) throws IOException {
        byte[] bytes = password.getBytes(StandardCharsets.UTF_8);
        out.writeByte('p');
        out.writeInt(bytes.length + 5);
        out.write(bytes);
        out.writeByte(0);
        out.flush();
    }

    private static void sendMd5(DataOutputStream out, String user, String password, byte[] body)
            throws IOException {
        byte[] salt = new byte[] {body[4], body[5], body[6], body[7]};
        try {
            MessageDigest md5 = MessageDigest.getInstance("MD5");
            byte[] inner = md5.digest((password + user).getBytes(StandardCharsets.UTF_8));
            md5.reset();
            md5.update(toHex(inner).getBytes(StandardCharsets.US_ASCII));
            md5.update(salt);
            String outer = "md5" + toHex(md5.digest());
            byte[] bytes = outer.getBytes(StandardCharsets.US_ASCII);
            out.writeByte('p');
            out.writeInt(bytes.length + 5);
            out.write(bytes);
            out.writeByte(0);
            out.flush();
        } catch (NoSuchAlgorithmException e) {
            throw new QuestDbException("MD5 not available", e);
        }
    }

    private void sendSimpleQuery(String sql) throws IOException {
        byte[] bytes = sql.getBytes(StandardCharsets.UTF_8);
        out.writeByte('Q');
        out.writeInt(bytes.length + 5);
        out.write(bytes);
        out.writeByte(0);
        out.flush();
    }

    private static List<String> parseRowDescription(byte[] body) {
        int count = readUnsignedShort(body, 0);
        List<String> columns = new ArrayList<>(count);
        int offset = 2;
        for (int i = 0; i < count; i++) {
            int end = indexOfZero(body, offset);
            columns.add(new String(body, offset, end - offset, StandardCharsets.UTF_8));
            offset = end + 1;
            offset += 18; // tableOid(4) columnIdx(2) typeOid(4) typeLen(2) typeMod(4) format(2)
        }
        return columns;
    }

    private static List<String> parseDataRow(byte[] body) {
        int count = readUnsignedShort(body, 0);
        List<String> row = new ArrayList<>(count);
        int offset = 2;
        for (int i = 0; i < count; i++) {
            int length = readInt(body, offset);
            offset += 4;
            if (length < 0) {
                row.add(null);
            } else {
                row.add(new String(body, offset, length, StandardCharsets.UTF_8));
                offset += length;
            }
        }
        return row;
    }

    private static String parseError(byte[] body) {
        String message = "unknown error";
        String state = "";
        int offset = 0;
        while (offset < body.length) {
            int code = body[offset] & 0xff;
            if (code == 0) {
                break;
            }
            int end = indexOfZero(body, offset + 1);
            String text = new String(body, offset + 1, end - offset - 1, StandardCharsets.UTF_8);
            if (code == 'M') {
                message = text;
            } else if (code == 'C') {
                state = text;
            }
            offset = end + 1;
        }
        return state.isEmpty() ? message : message + " [SQLSTATE " + state + "]";
    }

    private static int indexOfZero(byte[] body, int from) {
        for (int i = from; i < body.length; i++) {
            if (body[i] == 0) {
                return i;
            }
        }
        return body.length;
    }

    private static int readInt(byte[] body, int offset) {
        return ((body[offset] & 0xff) << 24)
                | ((body[offset + 1] & 0xff) << 16)
                | ((body[offset + 2] & 0xff) << 8)
                | (body[offset + 3] & 0xff);
    }

    private static int readUnsignedShort(byte[] body, int offset) {
        return ((body[offset] & 0xff) << 8) | (body[offset + 1] & 0xff);
    }

    private static String toHex(byte[] bytes) {
        StringBuilder out = new StringBuilder(bytes.length * 2);
        for (byte b : bytes) {
            out.append(Character.forDigit((b >> 4) & 0xf, 16));
            out.append(Character.forDigit(b & 0xf, 16));
        }
        return out.toString();
    }
}
