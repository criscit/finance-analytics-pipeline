with classified as (
  select
    *,
    'Ozon' as platform_name,
    case
      when operation_id is not null then 'operation_id'
    end as key_source,
    operation_id as source_key,
    case
      when status_nm in ('Успешная покупка', 'Покупка не удалась') then 'purchase'
      when status_nm in ('Успешный возврат', 'Возврат не удался') then 'refund'
      when status_nm in ('Успешное пополнение', 'Пополнение не удалось') then 'top_up'
      else 'unknown'
    end as operation_kind,
    case
      when status_nm in ('Успешная покупка', 'Успешное пополнение', 'Успешный возврат') then 'settled'
      when status_nm in ('Покупка не удалась', 'Возврат не удался', 'Пополнение не удалось') then 'failed'
      else 'unknown'
    end as operation_status
  from {{ ref('stg_load_ozon_transactions') }}
)
{{ marketplace_core() }}
