Kafka Streams es una biblioteca cliente para crear microservicios y aplicaciones de tiempo real de misión crítica, donde los datos de entrada y / o salida se almacenan en clusters de Kafka. Kafka Streams combina la simplicidad de escribir e implementar aplicaciones estándar de Java y Scala en el lado del cliente con los beneficios de la tecnología de clúster del lado del servidor de Kafka para hacer que estas aplicaciones sean altamente escalables, elásticas, tolerantes a fallos, distribuidas y mucho más.

Este ejemplo de inicio rápido mostrará cómo ejecutar una aplicación de transmisión codificada en esta biblioteca.
## WordCountDemo
***
```
package org.apache.kafka.streams.examples.wordcount;

import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.KafkaStreams;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.StreamsConfig;
import org.apache.kafka.streams.kstream.KStream;
import org.apache.kafka.streams.kstream.KTable;
import org.apache.kafka.streams.kstream.Produced;

import java.util.Arrays;
import java.util.Locale;
import java.util.Properties;
import java.util.concurrent.CountDownLatch;

public final class WordCountDemo {

    public static void main(final String[] args) {
        final Properties props = new Properties();
        props.put(StreamsConfig.APPLICATION_ID_CONFIG, "streams-wordcount");
        props.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092");
        props.put(StreamsConfig.CACHE_MAX_BYTES_BUFFERING_CONFIG, 0);
        props.put(StreamsConfig.DEFAULT_KEY_SERDE_CLASS_CONFIG, Serdes.String().getClass().getName());
        props.put(StreamsConfig.DEFAULT_VALUE_SERDE_CLASS_CONFIG, Serdes.String().getClass().getName());

        // setting offset reset to earliest so that we can re-run the demo code with the same pre-loaded data
        // Note: To re-run the demo, you need to use the offset reset tool:
        // https://cwiki.apache.org/confluence/display/KAFKA/Kafka+Streams+Application+Reset+Tool
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");

        final StreamsBuilder builder = new StreamsBuilder();

        final KStream<String, String> source = builder.stream("streams-plaintext-input");

        final KTable<String, Long> counts = source
            .flatMapValues(value -> Arrays.asList(value.toLowerCase(Locale.getDefault()).split(" ")))
            .groupBy((key, value) -> value)
            .count();

        // need to override value serde to Long type
        counts.toStream().to("streams-wordcount-output", Produced.with(Serdes.String(), Serdes.Long()));

        final KafkaStreams streams = new KafkaStreams(builder.build(), props);
        final CountDownLatch latch = new CountDownLatch(1);

        // attach shutdown handler to catch control-c
        Runtime.getRuntime().addShutdownHook(new Thread("streams-wordcount-shutdown-hook") {
            @Override
            public void run() {
                streams.close();
                latch.countDown();
            }
        });

        try {
            streams.start();
            latch.await();
        } catch (final Throwable e) {
            System.exit(1);
        }
        System.exit(0);
    }
}
```
***
Implementa el algoritmo de WordCount, que calcula un histograma de aparición de palabras a partir del texto de entrada,  es un algoritmo con estado que rastrea y actualiza los conteos de palabras. Sin embargo, dado que debe asumir datos de entrada potencialmente ilimitados, emitirá periódicamente su estado actual y los resultados mientras continúa procesando más datos porque no puede saber cuándo ha procesado "todos" los datos de entrada.

Iniciaremos Kafka y luego prepararemos los datos de entrada a un tema de Kafka, que posteriormente será procesado por una aplicación Kafka Streams.

### Paso 1: Descarga el código
Descarga la ultima versión y descomprimimos:
***
```
> tar -xzf kafka_2.11-2.1.0.tgz
> cd kafka_2.11-2.1.0
```
***
### Paso 2: Iniciamos el servidor Kafka

Kafka utiliza ZooKeeper, por lo que primero debe iniciar un servidor ZooKeeper, utilizaremos el script de conveniencia empaquetado con kafka para obtener una instancia de ZooKeeper de un solo nodo rápida.

***
```
> bin/zookeeper-server-start.sh config/zookeeper.properties
```
***
Ahora iniciamos el servidor Kafka:
***
```
> bin/kafka-server-start.sh config/server.properties
```
***
### Paso 3: Preparamos entrada e iniciamos el productor Kafka

A continuación, creamos el tema de entrada llamado streams-plaintext-input y el tema de salida llamado streams-wordcount-output :

***
```
> bin/kafka-topics.sh --create \
    --zookeeper localhost:2181 \
    --replication-factor 1 \
    --partitions 1 \
    --topic streams-plaintext-input
```
***
Nota: creamos el tema de salida con la compactación habilitada porque la secuencia de salida es una secuencia de registro de cambios .
***
```
> bin/kafka-topics.sh --create \
    --zookeeper localhost:2181 \
    --replication-factor 1 \
    --partitions 1 \
    --topic streams-wordcount-output \
    --config cleanup.policy=compact
```
***

Para comprobar con lo que hemos creado,se puede describir con la misma herramienta kafka-topics :
***
```
> bin/kafka-topics.sh --zookeeper localhost:2181 --describe

Topic:streams-plaintext-input   PartitionCount:1    ReplicationFactor:1 Configs:
    Topic: streams-plaintext-input  Partition: 0    Leader: 0   Replicas: 0 Isr: 0
Topic:streams-wordcount-output  PartitionCount:1    ReplicationFactor:1 Configs:cleanup.policy=compact
    Topic: streams-wordcount-output Partition: 0    Leader: 0   Replicas: 0 Isr: 0
```
***
### Paso 4: Iniciar la aplicación de Wordcount
El siguiente comando inicia la aplicación de demostración de WordCount:
***
```
> bin/kafka-run-class.sh org.apache.kafka.streams.examples.wordcount.WordCountDemo
```
***
La aplicación de demostración leerá las entradas del tema de entrada -texto llano-entrada , realizará los cálculos del algoritmo de WordCount en cada uno de los mensajes de lectura y escribirá continuamente sus resultados actuales en la salida de los temas de salida -wordcount-output . Por lo tanto, no habrá ninguna salida STDOUT excepto las entradas de registro, ya que los resultados se escriben de nuevo en Kafka.

Ahora podemos iniciar el productor de la consola en un terminal separado para escribir algunos datos de entrada a este tema:
***
```
> bin/kafka-console-producer.sh --broker-list localhost:9092 --topic streams-plaintext-input
```
***
e inspeccione la salida de la aplicación de demostración de WordCount leyendo su tema de salida con el consumidor de la consola en un terminal separado:
***
```
> bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 \
    --topic streams-wordcount-output \
    --from-beginning \
    --formatter kafka.tools.DefaultMessageFormatter \
    --property print.key=true \
    --property print.value=true \
    --property key.deserializer=org.apache.kafka.common.serialization.StringDeserializer \
    --property value.deserializer=org.apache.kafka.common.serialization.LongDeserializer
```
***
### Paso 5: Procesar algunos datos
Ahora escribamos un mensaje con el productor de la consola en el tema de entrada streams-plaintext-input ingresando una sola línea de texto y luego presionando <ENTER>. Esto enviará un nuevo mensaje al tema de entrada, donde la clave del mensaje es nula y el valor del mensaje es la línea de texto codificado por la cadena que acaba de ingresar (en la práctica, los datos de entrada para las aplicaciones generalmente se transmitirán de forma continua a Kafka, en lugar de ingresado manualmente como lo hacemos en este inicio rápido):
***
```
> bin/kafka-console-producer.sh --broker-list localhost:9092 --topic streams-plaintext-input
all streams lead to kafka
```
***
Este mensaje será procesado por la aplicación Wordcount y los siguientes datos de salida se escribirán en el tema streams-wordcount-output y serán impresos por el consumidor de la consola:
***
```
> bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 \
    --topic streams-wordcount-output \
    --from-beginning \
    --formatter kafka.tools.DefaultMessageFormatter \
    --property print.key=true \
    --property print.value=true \
    --property key.deserializer=org.apache.kafka.common.serialization.StringDeserializer \
    --property value.deserializer=org.apache.kafka.common.serialization.LongDeserializer
 
all     1
streams 1
lead    1
to      1
kafka   1
```
***
Aquí, la primera columna es la clave del mensaje Kafka en java.lang.Stringformato y representa una palabra que se está contando, y la segunda columna es el valor del mensaje en java.lang.Longformato, que representa el último recuento de la palabra.

Ahora continuemos escribiendo un mensaje más con el productor de la consola en el tema de entrada streams-plaintext-input . Ingrese la línea de texto "hello kafka streams" y presione <ENTER>. Su terminal debe verse así:
***
```
> bin/kafka-console-producer.sh --broker-list localhost:9092 --topic streams-plaintext-input
all streams lead to kafka
hello kafka streams
```
***
En su otra terminal en la que se está ejecutando el consumidor de la consola, observará que la aplicación WordCount escribió nuevos datos de salida:
***
```
> bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 \
    --topic streams-wordcount-output \
    --from-beginning \
    --formatter kafka.tools.DefaultMessageFormatter \
    --property print.key=true \
    --property print.value=true \
    --property key.deserializer=org.apache.kafka.common.serialization.StringDeserializer \
    --property value.deserializer=org.apache.kafka.common.serialization.LongDeserializer
 
all     1
streams 1
lead    1
to      1
kafka   1
hello   1
kafka   2
streams 2
```
***
Aquí, las últimas líneas impresas kafka 2 y streams 2 indican actualizaciones de las claves kafka y streams cuyos conteos se han incrementado de 1 a 2 . Cada vez que escriba más mensajes de entrada en el tema de entrada, observará cómo se agregan nuevos mensajes al tema streams-wordcount-output , que representan los recuentos de palabras más recientes calculados por la aplicación WordCount. 