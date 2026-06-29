create table user_decrypt_log
(
    id           int auto_increment
        primary key,
    user_id      bigint   not null,
    server_id    int      not null,
    decrypt_time datetime not null,
    constraint user_decrypt_log_ibfk_1
        foreign key (user_id) references sys_user (user_id),
    constraint user_decrypt_log_ibfk_2
        foreign key (server_id) references server_stats (id)
)
    comment '这个表是用来记录用户解密数据包的';

create index server_id
    on user_decrypt_log (server_id);

create index user_id
    on user_decrypt_log (user_id);

