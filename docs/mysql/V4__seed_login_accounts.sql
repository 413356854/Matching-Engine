-- 内置登录账号（管理后台 / 交易页登录使用）：
--   admin  / admin        管理后台默认账号（覆盖 V3 的初始密码）
--   dev007 / Aa123456     交易页默认账号
-- password_hash 为 BCrypt 哈希；首次登录后可通过
-- POST /api/admin/users/{userId}/reset-password 或 /admin/users/ 页面修改密码。
INSERT IGNORE INTO sys_user (username, password_hash, display_name)
VALUES ('admin', '$2a$10$PS2GItmh7G8MYSj7jZOoweIfiJHPw0RdCuoroI/JdNmQPo9Z6zTUu', '内置管理员');
UPDATE sys_user
SET password_hash = '$2a$10$PS2GItmh7G8MYSj7jZOoweIfiJHPw0RdCuoroI/JdNmQPo9Z6zTUu',
    display_name = '内置管理员'
WHERE username = 'admin';

INSERT IGNORE INTO sys_user (username, password_hash, display_name)
VALUES ('dev007', '$2a$10$QomwhGvx/d.txpp8370/fOyLhG5Bdd2BnQMWgIft4wvZlLO9pSTeS', '开发演示用户');
UPDATE sys_user
SET password_hash = '$2a$10$QomwhGvx/d.txpp8370/fOyLhG5Bdd2BnQMWgIft4wvZlLO9pSTeS'
WHERE username = 'dev007';
