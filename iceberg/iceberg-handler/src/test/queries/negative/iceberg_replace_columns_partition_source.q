-- a column only an older partition spec partitions on cannot be dropped by REPLACE COLUMNS either while the table holds
-- files of that spec

create external table ice_replace_source (id int, ts timestamp, region string)
    partitioned by spec (region)
stored by iceberg tblproperties ('format-version'='2');

insert into ice_replace_source values (1, '2024-01-01 10:07:00', 'eu'), (2, '2024-01-01 11:30:00', 'us');

alter table ice_replace_source set partition spec (day(ts));

insert into ice_replace_source values (3, '2024-01-02 09:07:30', 'us');

alter table ice_replace_source replace columns (id int, ts timestamp);
