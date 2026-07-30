{{ config(severity = 'warn') }}

-- fact_segmento_co debería tener exactamente 4 ciudades x 4 tipos = 16 filas
-- con los datos actuales. Si cambia no es necesariamente un error -- puede
-- ser que Habi entró a una ciudad nueva -- pero vale la pena revisarlo antes
-- de dar por buena la sustentación con un número de segmentos distinto.
select count(*) as filas
from {{ ref('fct_segmento_co') }}
having count(*) != 16
