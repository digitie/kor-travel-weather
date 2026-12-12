-- 운영 모양 합성 자료: run 18,000 × attempt 97 = 175만(최근 4 run의 388행만 미결 preparing, 나머지 93% 게시·7% 퇴역),
-- scope plan 전부, generation·receipt chunk는 최근 20만 행. 0056 schema에 psql로 넣는다(전·후 같은 자료).
\timing on
set synchronous_commit = off;
insert into weather_sync_runs (run_id, provider, dataset_key, status, started_at, finished_at)
select 'run-'||lpad(g::text,5,'0'), 'kma', 'ds'||(g%8), case when g%10=3 then 'failed' else 'success' end,
  now() - interval '26 days' + g * interval '2 minutes', now() - interval '26 days' + g*interval '2 minutes' + interval '1 minute'
from generate_series(1,18000) g;
-- 18000 runs x 97 attempts = 1,746,000. runs 17997..18000 (388 rows) stay pending (closed preparing).
create temp table a as
select g, (g-1)/97+1 as r, md5('s'||(g%5700))||md5('x'||(g%5700)) as sc, md5(g::text)::uuid::text as id
from generate_series(1,1746000) g;
insert into weather_export_attempts (attempt_id, run_id, owner_id, scope_key, execution_mode, planned_sources, plan_digest,
  owner_epochs, plan_closed_at, seal_digest, sealed_at, published_at, status, error_code, created_at)
select id, 'run-'||lpad(r::text,5,'0'), md5('o'||g)::uuid::text, md5('k'||(g%5700))||md5('k'||(g%5700)), 'native',
  json_build_array(sc), repeat('0',64), json_build_object(sc, r), t + interval '30 s', repeat('a',64),
  case when r >= 17997 or g%100 >= 93 then null else t + interval '90 s' end,
  case when r >= 17997 or g%100 >= 93 then null else t + interval '91 s' end,
  case when r >= 17997 then 'preparing' when g%100 >= 93 then 'failed' else 'sealed' end,
  case when r < 17997 and g%100 >= 93 then 'SUPERSEDED' end, t
from (select a.*, now() - interval '26 days' + r * interval '2 minutes' as t from a) s;
insert into weather_export_scope_plans (attempt_id, source_scope, namespace, descriptor, bound_at, data_revision_at, source_collected_at, expected_point_count, normalization_digest, source_input_digest, normalization_evidence)
select id, sc, md5('k'||(g%5700))||md5('k'||(g%5700)), json_build_object('provider','kma','dataset_key','ds','location_ids', json_build_array('loc-'||(g%5700)), 'pad', repeat('p', 60)), now(), now(), now(), 798, repeat('b',64), repeat('c',64), '{}'::json from a;
insert into weather_export_generations (generation_id, attempt_id, owner_id, seal_digest, namespace, data_revision_at, source_collected_at, content_digest, point_count, created_at)
select md5('g'||g)::uuid::text, id, md5('o'||g)::uuid::text, repeat('a',64), md5('k'||(g%5700))||md5('k'||(g%5700)), now(), now(), repeat('d',64), 798, now() - interval '26 days' + r * interval '2 minutes'
from a where not (r >= 17997 or g%100 >= 93) and g > 1546000;
insert into weather_export_chunks (attempt_id, chunk_key, artifact_digest, byte_count, point_count, covered_sources, source_collected_at, recorded_at, source_point_counts)
select id, 'c0', md5('d'||g)||md5('e'||g), 100000, 798, json_build_array(sc), now(), now(), json_build_object(sc, 798) from a where g > 1546000;
-- owners: latest attempt per scope owns it with epoch = run number (owner_epochs above)
insert into weather_export_scope_owners (source_scope, owner_epoch, active_attempt_id)
select distinct on (sc) sc, r, id from a order by sc, g desc;
vacuum analyze;
select count(*) filter (where status in ('preparing','sealed') and published_at is null) pending, count(*) from weather_export_attempts;
