-- 问数服务只读账号：只允许 SELECT，配合 ReadOnlyQueryExecutor 的入口写拦截
CREATE USER IF NOT EXISTS 'nl2sql_ro'@'%' IDENTIFIED BY 'nl2sql_ro123';
GRANT SELECT ON ride_platform.* TO 'nl2sql_ro'@'%';
FLUSH PRIVILEGES;
