create table server_stats
(
    id                    int auto_increment
        primary key,
    ip                    varchar(64)                        not null comment 'Server IP or URL',
    username              varchar(64)                        not null comment 'Login username',
    password              varchar(128)                       not null comment 'Login password (AES encrypted)',
    keygen_busy           int      default 0                 not null comment 'Keygen busy count',
    key_success           int      default 0                 not null comment 'Key success count',
    request_total         int      default 0                 not null comment 'Total request count',
    protocol              varchar(16)                        not null comment 'Protocol (http/https)',
    flag                  tinyint  default 1                 not null comment '1=enabled, 0=disabled',
    last_key_success_time datetime default CURRENT_TIMESTAMP not null comment 'Last key success time',
    constraint uk_server_stats_ip
        unique (ip),
    constraint protocol_check
        check (`protocol` in (_utf8mb4'http\',_utf8mb4'https\'))
)
collate=utf8mb4_general_ci row_format = DYNAMIC;
