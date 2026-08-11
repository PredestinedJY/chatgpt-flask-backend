-- ChatGPT 会话系统数据库初始化脚本
-- 执行方式: mysql -u root -p < schema.sql

CREATE DATABASE IF NOT EXISTS mysql_ai_message_data
  DEFAULT CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci;

USE mysql_ai_message_data;

-- 话题表（topic_id 使用后端生成的 UUID）
CREATE TABLE IF NOT EXISTS topics (
  topic_id    VARCHAR(90) PRIMARY KEY,
  user_id     INT NOT NULL DEFAULT 888,
  title       VARCHAR(255) NOT NULL,
  create_time DATETIME DEFAULT CURRENT_TIMESTAMP,
  is_temp     BOOLEAN DEFAULT FALSE
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

-- 消息表（path/parent_path 描述消息树中的位置，如 /0/1）
CREATE TABLE IF NOT EXISTS messages (
  id          INT PRIMARY KEY AUTO_INCREMENT,
  topic_id    VARCHAR(80) NOT NULL,
  role        VARCHAR(20) NOT NULL COMMENT 'user/assistant',
  content     TEXT NOT NULL,
  time        DATETIME NOT NULL,
  path        VARCHAR(255) NOT NULL COMMENT '如 /0/1',
  parent_path VARCHAR(255) COMMENT '如 /0',
  success     BOOLEAN DEFAULT FALSE,
  response    BOOLEAN DEFAULT FALSE,
  finish      BOOLEAN DEFAULT FALSE,
  created_at  DATETIME DEFAULT CURRENT_TIMESTAMP,
  KEY idx_topic_id (topic_id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;
