-- 内置登录账号（管理后台 / API 登录使用）：admin / admin123456
-- password_hash 为 BCrypt 哈希；首次登录后请通过
-- POST /api/admin/users/{userId}/reset-password 或 /admin/users/ 页面修改密码。
INSERT IGNORE INTO sys_user (username, password_hash, display_name)
VALUES ('admin', '$2a$10$cnlOdSOiCyBe3G3ngP.l1eFZC3H/9hiFfbNrveYEIzU.53mXkJNoG', '内置管理员');
