GRANT REPLICATION SLAVE, REPLICATION CLIENT ON *.* TO 'fluxpipe'@'%';
GRANT RELOAD ON *.* TO 'fluxpipe'@'%';
FLUSH PRIVILEGES;
USE fluxpipe_source;
CREATE TABLE IF NOT EXISTS events (
  id BIGINT PRIMARY KEY AUTO_INCREMENT,
  payload JSON NOT NULL,
  updated_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP
);
INSERT INTO events(payload) VALUES
  ('{\"message\":\"hello FluxPipe\",\"source\":\"seed\"}'),
  ('{\"message\":\"update this row to emit a CDC event\",\"source\":\"seed\"}');
