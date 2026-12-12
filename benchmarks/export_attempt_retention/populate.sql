-- 운영 1/4 규모 합성 자료(attempt 43.65만·수령 행 전부·현재 소유·head·일별 checkpoint). 0058 schema에 psql로 넣는다.
\timing on
set synchronous_commit = off;
-- 1/4 운영 규모: run 4,500 × attempt 97 = 436,500, 25일에 고르게. failed 30%, 최근 4 run 미결.
insert into weather_sync_runs (run_id, provider, dataset_key, status, started_at, finished_at)
select 'run-'||lpad(g::text,5,'0'), 'kma', 'ds'||(g%8), 'success',
  now() - interval '25 days' + g * interval '8 minutes', now() - interval '25 days' + g*interval '8 minutes' + interval '1 minute'
from generate_series(1,4500) g;
create temp table a as
select g, (g-1)/97+1 as r, md5('s'||(g%1425))||md5('x'||(g%1425)) as sc, md5(g::text)::uuid::text as id,
  now() - interval '25 days' + ((g-1)/97+1) * interval '8 minutes' as t
from generate_series(1,436500) g;
insert into weather_export_attempts (attempt_id, run_id, owner_id, scope_key, execution_mode, planned_sources, plan_digest,
  owner_epochs, plan_closed_at, seal_digest, sealed_at, published_at, status, error_code, failed_at, created_at)
select id, 'run-'||lpad(r::text,5,'0'), md5('o'||g)::uuid::text, md5('k'||(g%1425))||md5('k'||(g%1425)), 'native',
  json_build_array(sc), repeat('0',64), json_build_object(sc, r), t + interval '30 s', repeat('a',64),
  case when r >= 4497 or g%10 < 3 then null else t + interval '90 s' end,
  case when r >= 4497 or g%10 < 3 then null else t + interval '91 s' end,
  case when r >= 4497 then 'preparing' when g%10 < 3 then 'failed' else 'sealed' end,
  case when r < 4497 and g%10 < 3 then 'SUPERSEDED' end,
  case when r < 4497 and g%10 < 3 then t + interval '90 s' end, t
from a;
insert into weather_export_scope_plans (attempt_id, source_scope, namespace, descriptor, bound_at, data_revision_at, source_collected_at, expected_point_count, normalization_digest, source_input_digest, normalization_evidence)
select id, sc, md5('k'||(g%1425))||md5('k'||(g%1425)), json_build_object('provider','kma','dataset_key','ds','location_ids', json_build_array('loc-'||(g%1425)), 'pad', repeat('p', 300)), t, t, t, 798, repeat('b',64), repeat('c',64), '{}'::json from a;
insert into weather_export_expected_chunks (attempt_id, chunk_key, source_scopes, input_point_count, input_digest)
select id, 'c0', json_build_array(sc), 798, repeat('e',64) from a;
insert into weather_export_chunks (attempt_id, chunk_key, artifact_digest, byte_count, point_count, covered_sources, source_collected_at, recorded_at, source_point_counts)
select id, 'c0', encode(sha256(convert_to('p'||g, 'UTF8')), 'hex'), 100000, 798, json_build_array(sc), t, t, json_build_object(sc, 798) from a;
-- artifact: 최근 이틀의 receipt와, 오래된 attempt 중 0.1%(재사용으로 남은 artifact)만 남아 있다.
insert into weather_export_artifacts (digest, payload, byte_count, point_count, created_at)
select encode(sha256(convert_to('p'||g, 'UTF8')), 'hex'), convert_to('p'||g, 'UTF8'), octet_length(convert_to('p'||g, 'UTF8')), 1, t
from a where t > now() - interval '2 days' or g % 1000 = 0;
insert into weather_export_source_closures (attempt_id, source_scope, chunk_keys) select id, sc, '["c0"]' from a;
insert into weather_export_validated_chunks (attempt_id, chunk_key, artifact_digest, validated_at)
select id, 'c0', encode(sha256(convert_to('p'||g, 'UTF8')), 'hex'), t from a where not (r >= 4497 or g%10 < 3);
insert into weather_export_terminal_evidence (attempt_id, run_id, execution_mode, seal_digest, checked_at)
select id, 'run-'||lpad(r::text,5,'0'), 'native', repeat('a',64), t from a where not (r >= 4497 or g%10 < 3);
insert into weather_export_generations (generation_id, attempt_id, owner_id, seal_digest, namespace, data_revision_at, source_collected_at, content_digest, point_count, created_at)
select md5('g'||g)::uuid::text, id, md5('o'||g)::uuid::text, repeat('a',64), md5('k'||(g%1425))||md5('k'||(g%1425)), t, t, repeat('d',64), 798, t + interval '91 s'
from a where not (r >= 4497 or g%10 < 3);
-- 현재 소유: scope마다 마지막 attempt. head: scope마다 마지막 generation.
insert into weather_export_scope_owners (source_scope, owner_epoch, active_attempt_id)
select distinct on (sc) sc, r, id from a order by sc, g desc;
insert into weather_export_heads (namespace, source_scope, generation_id, version, data_revision_at, content_digest, source_collected_at)
select distinct on (namespace) namespace, repeat('b',64), generation_id, 1, data_revision_at, content_digest, source_collected_at
from weather_export_generations order by namespace, created_at desc;
insert into weather_daily_summary_progress (progress_id, published_at, generation_id, updated_at)
values (1, now() - interval '10 minutes', 'ffffffff-ffff-ffff-ffff-ffffffffffff', now());
vacuum analyze;
select pg_size_pretty(sum(pg_total_relation_size(c.oid))) family from pg_class c where relname in ('weather_export_attempts','weather_export_scope_plans','weather_export_expected_chunks','weather_export_chunks','weather_export_source_closures','weather_export_validated_chunks','weather_export_terminal_evidence');
select count(*) filter (where status='failed') failed, count(*) from weather_export_attempts;
