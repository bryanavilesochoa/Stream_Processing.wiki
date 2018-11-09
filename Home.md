***
# Stream Processing
## Objetivo General
* Profundizar el conocimiento y funcionamiento de Stream Processing.
## Objetivos Específicos
* Evaluar ciertas tecnologías que se utilizan Stream Processing(Storm, Flink y Samza).
* Familiarizarse con las tecnologías Storm, Flink y Samza.
## Introducción
Stream Processing es una tecnología de Big Data. Permite a los usuarios consultar el flujo continuo de datos y detectar condiciones rápidamente en un período de tiempo pequeño desde el momento en que se reciben los datos. El período de tiempo de detección puede variar desde unos pocos milisegundos hasta minutos. Por ejemplo, con el procesamiento de flujos, puede recibir una alerta consultando los flujos de datos provenientes de un sensor de temperatura y detectando cuándo la temperatura ha alcanzado el punto de congelación.
Es popularizado por Apache Storm, como una "tecnología como Hadoop pero puede dar resultados más rápido", después de lo cual se adoptó como una tecnología de Big Data.


![Stream Procesing](C:\Users\Public\Pictures\Sample Pictures)
## Estado del Arte
Big Data estableció que los conocimientos derivados de stream processing son valiosos. Tales ideas no son todas creadas iguales. Algunas ideas tienen valores mucho más altos poco después de que sucedió y ese valor disminuye muy rápidamente con el tiempo. Stream Processing apunta a tales escenarios. La fortaleza clave del procesamiento de flujo es que puede proporcionar información más rápida, a menudo dentro de milisegundos a segundos.
## ¿Por qué es necesario Stream Processing?
*Razón 1: Algunos datos vienen naturalmente como un flujo interminable de eventos. Para realizar el procesamiento por lotes, debe almacenarlo, detener la recopilación de datos en algún momento y procesar los datos. Luego tiene que hacer el siguiente lote y luego preocuparse por la agregación a través de varios lotes. Por el contrario, la transmisión maneja los flujos de datos interminables de forma elegante y natural. Puede detectar patrones, inspeccionar resultados, observar múltipes niveles de enfoque y también mirar fácilmente datos de múltiples flujos simultáneamente.

El procesamiento de secuencias se ajusta naturalmente a los datos de series de tiempo y detecta patrones a lo largo del tiempo. Por ejemplo, si está intentando detectar la duración de una sesión web en una secuencia interminable (este es un ejemplo de intentar detectar una secuencia). Es muy difícil hacerlo con lotes, ya que algunas sesiones se dividirán en dos lotes. El procesamiento de secuencias puede manejar esto fácilmente.

Si da un paso atrás y lo considera, las series de datos más continuas son datos de series de tiempo: sensores de tráfico, sensores de estado, registros de transacciones, registros de actividad, etc. Casi todos los datos de IoT son datos de series de tiempo. Por lo tanto, tiene sentido utilizar un modelo de programación que se ajuste de forma natural.

* Razón 2: el procesamiento por lotes permite que los datos se acumulen y traten de procesarlos al mismo tiempo mientras se procesan los datos de procesamiento a medida que llegan, por lo que se extiende el procesamiento en el tiempo. Por lo tanto, el procesamiento continuo puede funcionar con mucho menos hardware que el procesamiento por lotes. Además, el procesamiento de flujo también permite el procesamiento aproximado de consultas a través de la eliminación sistemática de la carga. Por lo tanto, el procesamiento de flujo encaja naturalmente en casos de uso donde las respuestas aproximadas son suficientes.

* Razón 3: A veces los datos son enormes y ni siquiera es posible almacenarlos. El procesamiento de flujo le permite manejar datos grandes del estilo del caballo de fuego y retener solo bits útiles.

* Razón 4: Finalmente, hay una gran cantidad de datos de transmisión disponibles (por ejemplo, transacciones de clientes, actividades, visitas a sitios web) y crecerán más rápido con los casos de uso de IoT (todo tipo de sensores). La transmisión es un modelo mucho más natural para pensar y programar esos casos de uso.

Sin embargo, Stream Processing tampoco es una herramienta para todos los casos de uso. Una buena regla general es que si el procesamiento necesita múltiples pasadas a través de datos completos o tiene acceso aleatorio (piense en un conjunto de datos de gráficos), entonces es complicado con la transmisión. Un gran caso de uso que falta en la transmisión son los algoritmos de aprendizaje automático para entrenar modelos. Por otro lado, si el procesamiento se puede realizar con una sola pasada sobre los datos o tiene una ubicación temporal (el procesamiento tiende a acceder a datos recientes) es un buen ajuste para la transmisión.
## ¿Cómo hacer Stream Processing?
Si desea crear una aplicación que maneje la transmisión de datos y tome decisiones en tiempo real, puede usar una herramienta o construirla usted mismo. La respuesta depende de cuánta complejidad planea manejar, cuánto quiere escalar, cuánta confiabilidad y tolerancia a fallos necesita, etc.

Si desea crear la aplicación usted mismo, coloque los eventos en un tema de intermediario de mensajes (por ejemplo, ActiveMQ, RabbitMQ o Kafka), escriba el código para recibir eventos de los temas en el intermediario (se convierten en su flujo) y luego publique los resultados de nuevo en el intermediario . Tal código se llama un actor.

Sin embargo, en lugar de codificar el escenario anterior desde cero, puede usar un marco de procesamiento de flujo para ahorrar tiempo. Un procesador de flujo de eventos le permite escribir la lógica para cada actor, conectar los actores y conectar los bordes a la (s) fuente (s) de datos. Puede enviar eventos directamente al procesador de transmisión o enviarlos a través de un intermediario.

Un procesador de flujo de eventos hará el trabajo duro recolectando datos, entregándolos a cada actor, asegurándose de que se ejecuten en el orden correcto, recolectando resultados, escalando si la carga es alta y manejando las fallas. Entre los ejemplos se encuentran Storm, Flink y Samza.

Desde 2016, ha surgido una nueva idea llamada Streaming SQL. Llamamos a un lenguaje que permite a los usuarios escribir consultas tipo SQL para consultar datos de transmisión como un lenguaje "Streaming SQL". Hay muchos lenguajes de transmisión de SQL en aumento.

Proyectos como WSO2 Stream Processor y SQLStreams soportan SQL por más de cinco años

* Apache Storm agregó soporte para Streaming SQL en 2016
* Apache Flink agregó soporte para Streaming SQL desde 2016
* Apache Kafka agregó soporte para SQL (que llamaron KSQL) en 2017 ,
*Apache Samza agregó soporte para SQL en 2017
Con los lenguajes Streaming SQL, los desarrolladores pueden incorporar rápidamente consultas de transmisión en sus aplicaciones. Para 2018, la mayoría de los procesadores Stream admiten el procesamiento de datos a través de un lenguaje Streaming SQL.

Vamos a entender cómo se asigna SQL a los flujos. Un flujo es una tabla de datos en movimiento. Piense en una tabla interminable donde aparecen nuevos datos a medida que pasa el tiempo. Una corriente es tal tabla. Un registro o una fila en una secuencia se llama un evento. Pero tiene un esquema y se comporta como una fila de base de datos. Para entender estas ideas, la charla de Tyler Akidau en Strata es un gran recurso.

Lo primero que hay que entender acerca de los flujos de SQL es que reemplaza las tablas con flujos.

Cuando escribe consultas SQL, consulta datos almacenados en una base de datos. Sin embargo, cuando escribe una consulta de Streaming SQL, la escribe en datos que están ahora, así como en los datos que vendrán en el futuro. Por lo tanto, la transmisión de consultas SQL nunca termina. ¿No es eso un problema? No, funciona porque la salida de esas consultas son secuencias. El evento se colocará en las secuencias de salida una vez que el evento coincida y los eventos de salida estén disponibles de inmediato.

## Bibliografía

* https://wso2.com/library/articles/2018/05/what-is-stream-processing/
* https://data-artisans.com/what-is-stream-processing
* https://www.sas.com/en_us/insights/articles/big-data/3-things-about-event-stream-processing.html

