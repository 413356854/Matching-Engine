package com.exchange.admin.web;

import com.exchange.admin.rpc.AccountRpcUnavailableException;
import com.exchange.admin.rpc.HistoryQueryUnavailableException;
import com.exchange.admin.rpc.OrderQueryUnavailableException;
import com.exchange.admin.trade.TradeGatewayUnavailableException;
import java.util.LinkedHashMap;
import java.util.Map;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.MethodArgumentNotValidException;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.RestControllerAdvice;

@RestControllerAdvice
public class ApiExceptionHandler {

    @ExceptionHandler(IllegalArgumentException.class)
    public ResponseEntity<Map<String, Object>> badRequest(IllegalArgumentException e) {
        return body(HttpStatus.BAD_REQUEST, e.getMessage());
    }

    /** 登录失败 / 用户禁用 / 未登录：401。 */
    @ExceptionHandler(InvalidCredentialsException.class)
    public ResponseEntity<Map<String, Object>> unauthorized(InvalidCredentialsException e) {
        return bodyWithReason(HttpStatus.UNAUTHORIZED, e.getMessage(), "INVALID_CREDENTIALS");
    }

    @ExceptionHandler(MethodArgumentNotValidException.class)
    public ResponseEntity<Map<String, Object>> validation(MethodArgumentNotValidException e) {
        String message = e.getBindingResult().getFieldErrors().stream()
                .findFirst()
                .map(error -> error.getField() + " " + error.getDefaultMessage())
                .orElse("validation failed");
        return body(HttpStatus.BAD_REQUEST, message);
    }

    /** 账户服务不可达（未启动 / 充值通道关闭）：503，便于调用方识别为可重试的基础设施错误。 */
    @ExceptionHandler(AccountRpcUnavailableException.class)
    public ResponseEntity<Map<String, Object>> unavailable(AccountRpcUnavailableException e) {
        return bodyWithReason(HttpStatus.SERVICE_UNAVAILABLE, e.getMessage(),
                "ACCOUNT_RPC_UNAVAILABLE");
    }

    /** 委托查询服务不可达/超时：503。 */
    @ExceptionHandler(OrderQueryUnavailableException.class)
    public ResponseEntity<Map<String, Object>> queryUnavailable(
            OrderQueryUnavailableException e) {
        return bodyWithReason(HttpStatus.SERVICE_UNAVAILABLE, e.getMessage(),
                "ORDER_QUERY_UNAVAILABLE");
    }

    /** 历史查询服务（history 服务 / QuestDB）不可达、超时或关闭：503。 */
    @ExceptionHandler(HistoryQueryUnavailableException.class)
    public ResponseEntity<Map<String, Object>> historyUnavailable(
            HistoryQueryUnavailableException e) {
        return bodyWithReason(HttpStatus.SERVICE_UNAVAILABLE, e.getMessage(),
                "HISTORY_QUERY_UNAVAILABLE");
    }

    /** 交易页 TCP 下单桥接不可达/超时/协议错误：503。 */
    @ExceptionHandler(TradeGatewayUnavailableException.class)
    public ResponseEntity<Map<String, Object>> gatewayUnavailable(
            TradeGatewayUnavailableException e) {
        return bodyWithReason(HttpStatus.SERVICE_UNAVAILABLE, e.getMessage(), e.reason());
    }

    private static ResponseEntity<Map<String, Object>> body(HttpStatus status, String message) {
        Map<String, Object> response = errorBody(status, message);
        return ResponseEntity.status(status).body(response);
    }

    private static ResponseEntity<Map<String, Object>> bodyWithReason(
            HttpStatus status, String message, String reason) {
        Map<String, Object> response = errorBody(status, message);
        response.put("reason", reason);
        return ResponseEntity.status(status).body(response);
    }

    private static Map<String, Object> errorBody(HttpStatus status, String message) {
        Map<String, Object> response = new LinkedHashMap<>();
        response.put("status", status.value());
        response.put("error", status.getReasonPhrase());
        response.put("message", message);
        return response;
    }
}
