Estos son algunos de los lenguajes que podemos encontrar para stream processing:

* **Apache Storm** agregó soporte para Streaming SQL en 2016
* **Apache Flink** agregó soporte para Streaming SQL desde 2016
* **Apache Kafka** agregó soporte para SQL (que llamaron KSQL) en 2017 
* **Apache Samza** agregó soporte para SQL en 2017

Con los lenguajes Streaming SQL, los desarrolladores pueden incorporar rápidamente consultas de transmisión en sus aplicaciones. Para 2018, la mayoría de los procesadores Stream admiten el procesamiento de datos a través de un lenguaje Streaming SQL.

Vamos a entender cómo se asigna SQL a los flujos. Un flujo es una tabla de datos en movimiento. Piense en una tabla interminable donde aparecen nuevos datos a medida que pasa el tiempo. Una corriente es tal tabla. Un registro o una fila en una secuencia se llama un evento. Pero tiene un esquema y se comporta como una fila de base de datos. Para entender estas ideas, la charla de Tyler Akidau en Strata es un gran recurso.

Lo primero que hay que entender acerca de los flujos de SQL es que reemplaza las tablas con flujos.

Cuando escribe consultas SQL, consulta datos almacenados en una base de datos. Sin embargo, cuando escribe una consulta de Streaming SQL, la escribe en datos que están ahora, así como en los datos que vendrán en el futuro. Por lo tanto, la transmisión de consultas SQL nunca termina. ¿No es eso un problema? No, funciona porque la salida de esas consultas son secuencias. El evento se colocará en las secuencias de salida una vez que el evento coincida y los eventos de salida estén disponibles de inmediato.