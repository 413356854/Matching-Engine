package com.exchange.admin.service;

import com.exchange.admin.store.AdminStores;
import com.exchange.admin.web.AdminDtos;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.security.SecureRandom;
import java.util.HexFormat;
import org.springframework.stereotype.Service;

@Service
public class ApiKeyService {

    private final AdminStores.ApiKeyStore apiKeyStore;
    private final SecureRandom random = new SecureRandom();

    public ApiKeyService(AdminStores.ApiKeyStore apiKeyStore) {
        this.apiKeyStore = apiKeyStore;
    }

    public AdminDtos.ApiKeyCreated create(AdminDtos.CreateApiKeyRequest request) {
        if (!apiKeyStore.userExists(request.userId())) {
            throw new IllegalArgumentException("user not found: " + request.userId());
        }
        byte[] bytes = new byte[32];
        random.nextBytes(bytes);
        String plaintext = "mftp_" + HexFormat.of().formatHex(bytes);
        String prefix = plaintext.substring(0, 12);
        String hash = sha256(plaintext);
        AdminDtos.ApiKeyView view = apiKeyStore.create(
                request.userId(),
                prefix,
                hash,
                request.label() == null ? "" : request.label(),
                request.permissions() == null ? "" : request.permissions());
        return new AdminDtos.ApiKeyCreated(view.id(), view.keyPrefix(), plaintext, view.label());
    }

    public AdminDtos.PageResponse<AdminDtos.ApiKeyView> list(long userId, int page, int size) {
        AdminUserService.validatePage(page, size);
        return new AdminDtos.PageResponse<>(
                apiKeyStore.listByUser(userId, page, size), page, size,
                apiKeyStore.countByUser(userId));
    }

    public static String sha256(String text) {
        try {
            return HexFormat.of().formatHex(
                    MessageDigest.getInstance("SHA-256").digest(text.getBytes(StandardCharsets.UTF_8)));
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException("SHA-256 not available", e);
        }
    }
}