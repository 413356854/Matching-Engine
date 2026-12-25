package com.exchange.admin.web;

/** 登录凭据无效、用户被禁用或登录态缺失：由 ApiExceptionHandler 映射为 401。 */
public class InvalidCredentialsException extends RuntimeException {

    public InvalidCredentialsException(String message) {
        super(message);
    }
}
