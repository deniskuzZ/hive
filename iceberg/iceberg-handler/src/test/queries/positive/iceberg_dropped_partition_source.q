--! qt:replace:/(\s+Statistics\: Num rows\: \d+ Data size\:\s+)\S+(\s+Basic stats\: \S+ Column stats\: \S+)/$1#Masked#$2/
-- SORT_QUERY_RESULTS

-- Iceberg allows dropping the source column of a partition field of a spec that is no longer the default. Hive refuses
-- it while the table holds files of that spec (iceberg_drop_column_partition_source.q), but other engines do not, and
-- going back to a snapshot taken before the drop brings such files back: every query on the table has to work. Rows
-- 1, 2 and 4 are files of the region spec, rows 3, 5 and 6 of the day(ts) spec. Once region is gone, the region
-- spec's partitions have no value left to tell them apart: Iceberg's own partitions table shows them as one partition
-- of no value, and so does Hive.

set hive.explain.user=false;
set hive.fetch.task.conversion=none;

create external table ice_dropped (id int, ts timestamp, region string)
    partitioned by spec (region)
stored by iceberg tblproperties ('format-version'='2');

insert into ice_dropped values
    (1, '2024-01-01 10:07:00', 'eu'),
    (2, '2024-01-01 11:30:00', 'us'),
    (4, '2024-01-02 13:45:00', 'eu');

alter table ice_dropped set partition spec (day(ts));

insert into ice_dropped values
    (3, '2024-01-02 09:07:30', 'us'),
    (5, '2024-01-03 08:07:59', 'eu'),
    (6, '2024-01-03 22:15:00', 'us');

alter table ice_dropped create tag both_specs;

-- with no file of the region spec left, region can go
truncate table ice_dropped;

alter table ice_dropped drop column region;

alter table ice_dropped execute set_current_snapshot('both_specs');

-- every row
select id, ts from ice_dropped;

select count(*) from ice_dropped;

-- the region spec's two partitions are one partition of no value now
show partitions ice_dropped;

-- a filter on the current spec's source column: rows 4, 5 and 6
select id from ice_dropped where ts > '2024-01-02 12:00:00';

-- a filter only the region spec's files can match (rows 1 and 2): the partition it reads takes the name the listing
-- above shows, so its basic statistics are found
explain select id from ice_dropped where ts < '2024-01-02 00:00:00';

select id from ice_dropped where ts < '2024-01-02 00:00:00';

-- a filter on a column that is no partition source: row 3
select id from ice_dropped where id = 3;

-- Iceberg's own view of the partitions once region is gone
select `partition`, spec_id, record_count, file_count from default.ice_dropped.partitions;

-- a dropped source under a transform of a fixed result type (bucket): the old files still hold their bucket, but the
-- table no longer tells the buckets apart
create external table ice_dropped_bucket (id int, ts timestamp, region string)
    partitioned by spec (bucket(2, region))
stored by iceberg tblproperties ('format-version'='2');

insert into ice_dropped_bucket values
    (1, '2024-01-01 10:07:00', 'eu'),
    (2, '2024-01-01 11:30:00', 'us'),
    (4, '2024-01-02 13:45:00', 'ap');

alter table ice_dropped_bucket set partition spec (day(ts));

insert into ice_dropped_bucket values
    (3, '2024-01-02 09:07:30', 'us'),
    (5, '2024-01-03 08:07:59', 'eu');

alter table ice_dropped_bucket create tag both_specs;

-- with no file of the region spec left, region can go
truncate table ice_dropped_bucket;

alter table ice_dropped_bucket drop column region;

alter table ice_dropped_bucket execute set_current_snapshot('both_specs');

show partitions ice_dropped_bucket;

-- only the bucket spec's files can match (rows 1 and 2)
explain select id from ice_dropped_bucket where ts < '2024-01-02 00:00:00';

select id from ice_dropped_bucket where ts < '2024-01-02 00:00:00';

select count(*) from ice_dropped_bucket;

select `partition`, spec_id, record_count, file_count from default.ice_dropped_bucket.partitions;


-- the name each row's own file partition renders is the one the listing shows
select id, partition__name from ice_dropped;

select id, partition__name from ice_dropped_bucket;
