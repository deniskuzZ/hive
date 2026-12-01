-- Iceberg resolves a Parquet file's columns by field id, Hive's pushed filter (SearchArgument) names the table's
-- columns: in a file written before a rename a column can carry another column's current name, so the vectorized
-- reader prunes the file's row groups with the filter on the file's names
set hive.vectorized.execution.enabled=true;
set hive.fetch.task.conversion=none;

-- two columns swap names: field 1 (values 1-5) becomes b, field 2 (values 101-105) becomes a
create table sarg_swap (a int, b int) stored by iceberg stored as parquet tblproperties ('format-version'='2');
insert into sarg_swap values (1, 101), (2, 102), (3, 103), (4, 104), (5, 105);
alter table sarg_swap change column a tmp int;
alter table sarg_swap change column b a int;
alter table sarg_swap change column tmp b int;
select * from sarg_swap order by b;
-- b = 4, a = 104
select * from sarg_swap where a = 104;
select * from sarg_swap where b = 4;
-- b = 1 and b = 4
select * from sarg_swap where a = 104 or b = 1 order by b;

-- a column renamed to a name the old file does not have: c = 4, b = 104
create table sarg_rename (a int, b int) stored by iceberg stored as parquet tblproperties ('format-version'='2');
insert into sarg_rename values (1, 101), (2, 102), (3, 103), (4, 104), (5, 105);
alter table sarg_rename change column a c int;
select * from sarg_rename where c = 4;

-- a dropped column re-added under its name: the old file has no value for the new field, its rows read null
create table sarg_readd (a int, b int) stored by iceberg stored as parquet tblproperties ('format-version'='2');
insert into sarg_readd values (1, 11), (2, 12);
alter table sarg_readd replace columns (b int);
alter table sarg_readd add columns (a int);
insert into sarg_readd values (13, 3);
select * from sarg_readd order by b;
-- b = 11 and b = 12
select * from sarg_readd where a is null order by b;
-- b = 13, a = 3
select * from sarg_readd where a = 3;
