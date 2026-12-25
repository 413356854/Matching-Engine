package com.exchange.bootstrap.history;

import com.exchange.history.HistoryReader;
import com.exchange.history.PgWireClient;
import java.util.ArrayList;
import java.util.List;

/** 控制台表格输出（历史库 CLI 共用）。 */
public final class ConsoleTable {

    private ConsoleTable() {
    }

    public static void print(PgWireClient.ResultSet result) {
        List<String> columns = result.columns();
        if (columns.isEmpty()) {
            System.out.println("(no rows)");
            return;
        }
        List<Integer> widths = new ArrayList<>(columns.size());
        for (String column : columns) {
            widths.add(column.length());
        }
        for (List<String> row : result.rows()) {
            for (int i = 0; i < columns.size(); i++) {
                widths.set(i, Math.max(widths.get(i), cell(row, i).length()));
            }
        }
        StringBuilder header = new StringBuilder();
        StringBuilder separator = new StringBuilder();
        for (int i = 0; i < columns.size(); i++) {
            header.append(pad(columns.get(i), widths.get(i))).append("  ");
            separator.append("-".repeat(widths.get(i))).append("  ");
        }
        System.out.println(header.toString().stripTrailing());
        System.out.println(separator.toString().stripTrailing());
        for (List<String> row : result.rows()) {
            StringBuilder line = new StringBuilder();
            for (int i = 0; i < columns.size(); i++) {
                line.append(pad(cell(row, i), widths.get(i))).append("  ");
            }
            System.out.println(line.toString().stripTrailing());
        }
        System.out.println("(" + result.rowCount() + " rows)");
    }

    private static String cell(List<String> row, int index) {
        if (index >= row.size()) {
            return "";
        }
        String value = row.get(index);
        return value == null ? "NULL" : value;
    }

    private static String pad(String value, int width) {
        return value.length() >= width ? value : value + " ".repeat(width - value.length());
    }
}
