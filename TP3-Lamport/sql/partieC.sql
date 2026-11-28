CREATE DATABASE replica_A;
CREATE DATABASE replica_B;

USE replica_A;
CREATE TABLE user_profile (
    id INT PRIMARY KEY,
    name VARCHAR(100),
    email VARCHAR(100),
    version INT DEFAULT 0
);
INSERT INTO user_profile(id, name, email, version)
VALUES (1, 'Alice', 'alice@mail.com', 1);

USE replica_B;
CREATE TABLE user_profile (
    id INT PRIMARY KEY,
    name VARCHAR(100),
    email VARCHAR(100),
    version INT DEFAULT 0
);
INSERT INTO user_profile(id, name, email, version)
VALUES (1, 'Alice', 'alice@mail.com', 1);

CREATE USER IF NOT EXISTS 'tp3'@'localhost' IDENTIFIED BY 'tp3';
GRANT ALL PRIVILEGES ON replica_A.* TO 'tp3'@'localhost';
GRANT ALL PRIVILEGES ON replica_B.* TO 'tp3'@'localhost';
FLUSH PRIVILEGES;
