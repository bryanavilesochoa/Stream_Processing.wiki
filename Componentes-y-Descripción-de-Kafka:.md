**1.Corredor._**
El clúster Kafka generalmente consiste en múltiples corredores para mantener el equilibrio de carga. Los corredores Kafka son apátridas, por lo que utilizan ZooKeeper para mantener su estado de agrupación. Una instancia de Kafka broker puede manejar cientos de miles de lecturas y escrituras por segundo y cada broker puede manejar TB de mensajes sin impacto en el rendimiento. La elección del líder del corredor Kafka puede ser realizada por ZooKeeper.

**2.ZooKeeper._**
ZooKeeper se utiliza para administrar y coordinar el agente Kafka. El servicio ZooKeeper se usa principalmente para notificar al productor y al consumidor acerca de la presencia de cualquier corredor nuevo en el sistema Kafka o la falla del corredor en el sistema Kafka. Según la notificación recibida por el Zookeeper con respecto a la presencia o falla del corredor, el productor y el consumidor toman la decisión y comienzan a coordinar su tarea con algún otro agente.

**3.Productores._**
Los productores empujan los datos a los corredores. Cuando se inicia el nuevo intermediario, todos los productores lo buscan y envían automáticamente un mensaje a ese nuevo intermediario. El productor de Kafka no espera los reconocimientos del agente y envía los mensajes tan rápido como el agente puede manejarlos.

**4.Los consumidores._**
Dado que los corredores Kafka son apátridas, lo que significa que el consumidor debe mantener cuántos mensajes se han consumido mediante el uso de la compensación de partición. Si el consumidor reconoce un desplazamiento de mensaje particular, implica que el consumidor ha consumido todos los mensajes anteriores. El consumidor emite una solicitud de extracción asíncrona al agente para tener un búfer de bytes listo para consumir. Los consumidores pueden rebobinar o saltar a cualquier punto de una partición simplemente proporcionando un valor de compensación. El valor de compensación del consumidor es notificado por ZooKeeper.