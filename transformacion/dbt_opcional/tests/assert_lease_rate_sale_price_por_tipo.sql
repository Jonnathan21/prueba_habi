{{ config(severity = 'warn') }}

-- Regla observada en la fuente (100% consistente en los 6000 registros):
-- lease_rate solo existe si transaction_type = 'Lease', y esas filas nunca
-- traen sale_price. Si aparece una fila que la rompe, cambió el significado
-- de transaction_type o hay un error de captura en el origen.
select *
from {{ ref('stg_usa_transactions') }}
where (transaction_type = 'Lease' and (lease_rate is null or sale_price is not null))
   or (transaction_type != 'Lease' and lease_rate is not null)
