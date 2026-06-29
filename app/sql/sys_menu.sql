create table sys_menu
(
    menu_id     bigint auto_increment comment 'Menu ID'
        primary key,
    menu_name   varchar(50)              not null comment 'Menu name',
    parent_id   bigint       default 0   null comment 'Parent menu ID',
    order_num   int          default 0   null comment 'Display order',
    path        varchar(200) default ''  null comment 'Route path',
    component   varchar(255)             null comment 'Component path',
    query       varchar(255)             null comment 'Route params',
    route_name  varchar(50)  default ''  null comment 'Route name',
    is_frame    int          default 1   null comment 'External link (0=yes, 1=no)',
    is_cache    int          default 0   null comment 'Cache (0=yes, 1=no)',
    menu_type   char         default ''  null comment 'Menu type (M=directory, C=menu, F=button)',
    visible     char         default '0' null comment 'Visibility (0=show, 1=hidden)',
    status      char         default '0' null comment 'Status (0=active, 1=disabled)',
    perms       varchar(100)             null comment 'Permission identifier',
    icon        varchar(100) default '#' null comment 'Menu icon',
    create_by   varchar(64)  default ''  null comment 'Created by',
    create_time datetime                 null comment 'Created time',
    update_by   varchar(64)  default ''  null comment 'Updated by',
    update_time datetime                 null comment 'Updated time',
    remark      varchar(500) default ''  null comment 'Remark'
)
    comment 'Menu permissions table';
