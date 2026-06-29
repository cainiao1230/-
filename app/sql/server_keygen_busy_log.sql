create table server_keygen_busy_log
(
    id        int auto_increment
        primary key,
    server_id int      not null,
    busy_time datetime not null,
    constraint server_keygen_busy_log_ibfk_1
        foreign key (server_id) references server_stats (id)
)
    comment '这个表是记录那条让服务器繁忙的数据';

create index server_id
    on server_keygen_busy_log (server_id);

