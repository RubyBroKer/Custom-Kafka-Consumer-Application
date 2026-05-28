package com.mycompany.kafka;
import java.util.Properties;
import java.util.function.Consumer;
import java.util.regex.Pattern;
import java.time.Duration;
import java.util.Arrays;
import java.util.Iterator;

import org.apache.kafka.clients.consumer.*;
import org.apache.kafka.common.serialization.*;

public class App 
{

    public final static String BOOTSTRAP_SERVER = "localhost:9092";

    public static KafkaConsumer<String, String> createConsumer(){
        final Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, BOOTSTRAP_SERVER);
        props.put(ConsumerConfig.GROUP_ID_CONFIG, "my-app");
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());

        KafkaConsumer<String, String> consumer = new KafkaConsumer<String, String>(props);
        consumer.subscribe(Arrays.asList("DemoTopic"));

        return consumer;
    }

    public static void runConsumer() throws InterruptedException{

        KafkaConsumer<String, String> consumer = createConsumer();

        consumer.poll(Duration.ofMillis(0));
        consumer.seekToBeginning(consumer.assignment());

        int numTries = 5;
        int recordsCount = 0;

        while (true){
            final ConsumerRecords<String, String> consumerRecords = consumer.poll(Duration.ofMillis(30000));
            if (consumerRecords.count() == 0){
                recordsCount++;
                if (recordsCount >numTries)
                    break;
                else
                    continue;

            }

            ConsumerRecord<String, String> consumerRecord = null;

            for(Iterator <ConsumerRecord<String, String>> record = consumerRecords.iterator(); record.hasNext();)
            {
                consumerRecord = record.next();

                System.out.println(
                    "Consumer Record Key -" + consumerRecord.key() +
                    " Value - " + consumerRecord.value() +
                    " Partition - " + consumerRecord.partition() +
                    " Offset - " + consumerRecord.offset() + "\n"
                );
            }
            consumerRecord = null;
            System.out.println("Consuming records is complete");
        }


    }

    public static void main( String[] args )
    {

        try{
            runConsumer();
        }
        catch (Exception exception){
            System.out.println("Error occured while consuming" + exception.getMessage());
        }
        System.out.println( "Hello World!" );
    }
}
