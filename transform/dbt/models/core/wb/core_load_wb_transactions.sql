with classified as (
  select
    *,
    'WB' as platform_name,
    case
      when operation_id is not null then 'operation_id'
      when receipt_url is not null then 'receipt_url'
      when order_item_num is null and item_nm is null then 'load_key'
    end as key_source,
    coalesce(operation_id, receipt_url, __load_key) as source_key,
    case
      when operation_type_nm in ('Оплата', 'Оплата по СБП') then 'purchase'
      when operation_type_nm = 'Подписка ВБ Клуба' then 'subscription'
      when operation_type_nm like 'Пополнение%' then 'top_up'
      when operation_type_nm like 'Возврат%' then 'refund'
      else 'unknown'
    end as operation_kind,
    case
      when status_nm is null or status_nm in ('Успех', 'Успешно') then 'settled'
      when regexp_matches(lower(status_nm), 'не удал|отклон|отмен|ошиб|неуспеш') then 'failed'
      else 'unknown'
    end as operation_status
  from {{ ref('stg_load_wb_transactions') }}
)
{{ marketplace_core() }}
