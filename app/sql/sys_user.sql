create table sys_user
(
    user_id               bigint auto_increment comment 'User ID'
        primary key,
    user_name             varchar(30)                  not null comment 'Username',
    phonenumber           varchar(11)  default ''      null comment 'Phone number',
    sex                   char         default '0'     null comment 'Gender (0=male, 1=female, 2=unknown)',
    password              varchar(100) default ''      null comment 'Password (AES encrypted)',
    status                char         default '0'     null comment 'Status (0=active, 1=disabled)',
    login_ip              varchar(128) default ''      null comment 'Last login IP',
    login_date            datetime                     null comment 'Last login time',
    pwd_update_date       datetime                     null comment 'Password last update time',
    priority              int          default 1       null comment 'Priority (lower = higher priority)',
    remaining_requests    int          default 0       null comment 'Remaining request count (-1 = unlimited)',
    total_requests        int          default -1      null comment 'Total request quota (-1 = unlimited)',
    create_by             varchar(64)  default 'admin' null comment 'Created by',
    create_time           datetime                     null comment 'Created time',
    update_by             varchar(64)  default 'admin' null comment 'Updated by',
    update_time           datetime                     null comment 'Updated time',
    remark                varchar(500)                 null comment 'Remark',
    lastRequestTime       datetime                     null comment 'Last request time',
    totalUpdateTime       datetime                     null comment 'Total update time',
    decrypt_success_count int          default 0       null comment 'Decrypt success count',
    decrypt_percent       int          default 100     not null comment 'Decrypt pass-through percentage',
    last_request_lng      decimal(10, 6)               null comment 'Last request longitude',
    last_request_lat      decimal(10, 6)               null comment 'Last request latitude'
)
    comment 'User table';
