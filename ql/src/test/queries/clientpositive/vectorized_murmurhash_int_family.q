--! qt:dataset:tpch_0_001.lineitem
--! qt:dataset:tpch_0_001.partsupp
set hive.mapred.mode=nonstrict;
set hive.explain.user=false;
set hive.fetch.task.conversion=none;

-- The vectorized murmur_hash of each INT family type must equal the row mode one

create table murmur_types (b boolean, t tinyint, s smallint, i int, l bigint, str string) stored as orc;
insert into murmur_types values
  (true, 1, 1000, 100000, 10000000000, 'a'),
  (false, -1, -1000, -100000, -10000000000, 'b'),
  (true, 127, 32767, 2147483647, 9223372036854775807, 'c'),
  (false, -128, -32768, -2147483648, -9223372036854775807, 'd'),
  (null, null, null, null, null, null);

set hive.vectorized.execution.enabled=true;

select sum(murmur_hash(b, t)), sum(murmur_hash(s, i)), sum(murmur_hash(i, l)), sum(murmur_hash(l, l)),
       sum(murmur_hash(str, b)), sum(murmur_hash(str, s)), sum(murmur_hash(murmur_hash(l, l), l))
from murmur_types;

set hive.vectorized.execution.enabled=false;

select sum(murmur_hash(b, t)), sum(murmur_hash(s, i)), sum(murmur_hash(i, l)), sum(murmur_hash(l, l)),
       sum(murmur_hash(str, b)), sum(murmur_hash(str, s)), sum(murmur_hash(murmur_hash(l, l), l))
from murmur_types;

-- A multi-column semijoin whose build side (Parquet, excluded from vectorization) runs row by row and whose probe
-- side (ORC) runs vectorized must return the rows of the join without the semijoin

create table li stored as orc as
select l_partkey, l_suppkey,
       cast(l_partkey as bigint) l_partkey_l, cast(l_suppkey as bigint) l_suppkey_l,
       cast(l_partkey * 10000 + l_suppkey as bigint) l_key_l
from tpch_0_001.lineitem;
create table ps stored as parquet as
select ps_partkey, ps_suppkey,
       cast(ps_partkey as bigint) ps_partkey_l, cast(ps_suppkey as bigint) ps_suppkey_l,
       cast(ps_partkey * 10000 + ps_suppkey as bigint) ps_key_l, ps_availqty
from tpch_0_001.partsupp;
analyze table li compute statistics for columns;
analyze table ps compute statistics for columns;

set hive.vectorized.execution.enabled=true;
set hive.vectorized.input.format.excludes=org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat;
set hive.tez.bigtable.minsize.semijoin.reduction=100000000;
set hive.tez.dynamic.semijoin.reduction=false;

select count(*)
from li inner join ps on li.l_partkey = ps.ps_partkey and li.l_suppkey = ps.ps_suppkey
where ps.ps_availqty < 15;

set hive.tez.dynamic.semijoin.reduction=true;
set hive.tez.dynamic.semijoin.reduction.multicolumn=true;

-- Two INT keys: the semijoin hashes them with hash(l_partkey, l_suppkey)

select /*+ semi(ps, ps_partkey, li, 1000), semi(ps, ps_suppkey, li, 1000)*/ count(*)
from li inner join ps on li.l_partkey = ps.ps_partkey and li.l_suppkey = ps.ps_suppkey
where ps.ps_availqty < 15;

-- Three BIGINT keys: the semijoin hashes them with hash(hash(k1, k2), k3), whose first argument is an INT

explain vectorization expression
select /*+ semi(ps, ps_partkey_l, li, 1000), semi(ps, ps_suppkey_l, li, 1000), semi(ps, ps_key_l, li, 1000)*/ count(*)
from li inner join ps
  on li.l_partkey_l = ps.ps_partkey_l and li.l_suppkey_l = ps.ps_suppkey_l and li.l_key_l = ps.ps_key_l
where ps.ps_availqty < 15;

select /*+ semi(ps, ps_partkey_l, li, 1000), semi(ps, ps_suppkey_l, li, 1000), semi(ps, ps_key_l, li, 1000)*/ count(*)
from li inner join ps
  on li.l_partkey_l = ps.ps_partkey_l and li.l_suppkey_l = ps.ps_suppkey_l and li.l_key_l = ps.ps_key_l
where ps.ps_availqty < 15;
