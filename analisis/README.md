# El mercado creció 6% en 2024. Habi, en promedio, no lo capturó.

*Análisis del ciclo compra → remodelación → venta, Colombia 2024*

## En una frase

El portafolio de Habi en Colombia tuvo un margen implícito promedio de **-0.28%**
en 2024 — prácticamente en punto de equilibrio — mientras el mercado inmobiliario
colombiano en general **se apreció 6%** en el mismo período. Solo 7 de 16
combinaciones de ciudad y tipo de propiedad fueron rentables.

## Qué se hizo

Se cruzó la data interna de Habi (45,900 transacciones en Colombia, 2024) con el
índice de precios de vivienda por país. Para cada combinación de **ciudad × tipo
de propiedad**, se comparó el precio promedio al que Habi compra contra el precio
promedio al que vende, para estimar un **margen implícito** — y también qué
porcentaje del inventario adquirido efectivamente se termina vendiendo (**tasa de
conversión**).

> *Nota de alcance:* esto es un margen a nivel de segmento, comparando promedios,
> no el margen de cada propiedad individual (la fuente no permite rastrear una
> propiedad específica desde que se compra hasta que se vende). Tampoco incluye
> el costo real de remodelación — solo compara precio de compra vs. precio de
> venta. Es una señal direccional fuerte, no un P&L exacto.

## El hallazgo principal

![Margen implícito por segmento](img/margen_por_segmento.png)

Los segmentos se dividen casi a la mitad entre rentables y no rentables, y el
rango es amplio: de **+5.4%** (Bogotá, Apartaestudio) a **-4.9%** (Cali, Casa).
No es un problema puntual de una ciudad — Bogotá, Medellín, Cali y Barranquilla
tienen *tanto* su mejor como su peor segmento entre los 16.

**Lo que no explica la diferencia: la tasa de conversión.** Todos los segmentos
convierten entre 39% y 44% de su inventario comprado en ventas — prácticamente
plano. La brecha de rentabilidad no viene de que unos segmentos vendan mejor o
peor; viene de la relación entre precio de compra y precio de venta.

## Por qué esto importa: el contexto de mercado

![Índice de precios Colombia 2024](img/indice_macro_co_2024.png)

El índice de precios de vivienda en Colombia subió de forma sostenida durante
2024 (+6% de enero a diciembre). En un mercado que sube, el margen implícito
del portafolio debería, en promedio, ser positivo — cualquier propiedad
comprada y vendida meses después debería reflejar al menos parte de esa
apreciación. Que el promedio esté en -0.28% sugiere que algo distinto a las
condiciones de mercado está erosionando el margen: precio de compra poco
disciplinado, costo de remodelación no compensado en el precio de venta, o
tiempo de holding que no está capturando bien la tendencia.

## Recomendación

1. **Priorizar la próxima ola de adquisiciones en:** Bogotá/Apartaestudio,
   Medellín/Casa y Cali/Apartamento — los tres segmentos con mejor margen
   implícito y volumen de pipeline comparable al resto (~1,600-1,750
   transacciones cada uno, no son casos aislados).
2. **Poner en revisión los criterios de compra en:** Cali/Casa,
   Medellín/Apartaestudio y Bogotá/Local — los tres con peor margen. No se
   recomienda pausar la operación ahí sin más contexto, pero sí auditar qué
   está pasando: ¿se está comprando por encima de un precio razonable? ¿el
   costo de remodelación en esas tipologías es más alto de lo que se está
   trasladando al precio de venta?
3. **Investigar la brecha entre apreciación de mercado (+6%) y margen
   implícito del portafolio (-0.28%)** — es la pregunta de negocio más
   importante que este análisis abre, no la que cierra. Requiere cruzar esto
   con costos reales de remodelación y tiempos de holding por propiedad, que
   no están en la fuente de datos usada aquí.

## Qué no dice este análisis (límites honestos)

- No incluye costo de remodelación real (solo compara precio de compra vs. venta).
- No controla por el tiempo entre compra y venta de cada propiedad, así que
  parte de la variación de margen puede deberse a *cuándo* dentro de 2024 se
  compró/vendió cada unidad, no solo a *dónde* o *qué tipo*.
- Es un solo año (2024) de una sola fuente — no valida si el patrón es
  consistente año a año.
