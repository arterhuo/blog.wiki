# Kafka学习

记录一下kafka学习的路程，以及一些相关的思考

## 场景

任何一项通用的技术都是由于某些痛点场景产生的，MQ也不例外，总结看来目前有如下几种场景

- 解耦

- 异步

- 削峰填谷

- 本地消息表(分布式事务）

#### 解耦

先看一下没解耦前的情况，假设A、B、C、D系统，A系统的发生变化需要通知B、C、D系统进行变更


![](/arterhuo/blog/blob/master/preview-image-20200816184016812.png)

上述有两个问题

1. **增删系统需要影响所有下级服务**

2. 时刻考虑B、C、D系统挂了需如何处理、数据是否要重发、是否需要持久化等。这完全不属于A系统的职责

使用MQ进行解耦之后

![](/arterhuo/blog/blob/master/preview-image-20200816184041763.png)

1. 增删系统只需要和MQ交互，不会影响其他链路系统
2. 非A系统的技术职责有MQ来负责

#### 异步

上述采用的是串行编程，所以如果步骤1 = 100ms，步骤2 = 150，步骤3 = 200ms，整个执行下来就需要400ms，而如果使用MQ的方式，发送到MQ = 10ms + min(1,2,3) ms。

异步编程也能达到上述的效果，所以不是核心场景~

#### 削峰填谷

MQ优秀的性能和高吞吐量经常用于秒杀的场景。通常情况下db的性能是远低于mq的，将数据异步打到MQ上，然后系统根据自己的承载能力去拉去消息进行消费

![](/arterhuo/blog/blob/master/image-20200816193619556.png)

#### 本地消息表

![](/arterhuo/blog/blob/master/本地消费表.png)

利用来`事务` + `定时任务` 的方式保证最终一致性

### MQ使用的时候需要考虑的一些问题

1. 是否必须要引入MQ

2. 消息丢失
3. 重复消费
4. 可靠性

## Kafka介绍

kafka是LinkedIn公司采用Scala语言开发的多副本、多分区且基于Zookeeper的分布式消息系统

### 从观察者模式到生产者消费者模式

单机情况下并不需要引入MQ，但是也存在和上述场景类似的现象，有些文章也将`观察者模式 等于 发布订阅模式`，因为只是场景不同，本质来说都是`感应变化，响应变化`。`发布订阅模式`的使用相当广泛，阻塞队列就使用了此模式

![](/arterhuo/blog/blob/master/观察者模式.png)

![](/arterhuo/blog/blob/master/生产者消费模式.png)

#### kafka架构图

基于生产者-消费者模式下，kafka的架构图如下图所示



![](/arterhuo/blog/blob/master/架构图.png)
注：盗图侵删

1. Producer（生产者) 发送消息到broker
2. Kafka-broker保存消息到`磁盘`
3. Consumer（消费者)通过`拉模式`从kafka拉取消息
4. zookeeper负责元数据的管理，以及leader的选举等功能

#### 生产者

##### 生产者整体架构

![](/arterhuo/blog/blob/master/生产者整体架构图.png)

 注：盗图侵删



##### 生产者代码

```
package demo;
import com.alibaba.fastjson.JSONObject;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;

import java.util.Properties;
import java.util.concurrent.TimeUnit;

public class ProducerTest {


  public static void main(String[] args) {
    ProducerRecord<String, String> record = new ProducerRecord<>("topic-demo", "hello,kafka");
    KafkaProducer<String, String> producer = new KafkaProducer<>(initConfig());
    for (int i = 0; i < 4; i++) {
      try {
        TimeUnit.SECONDS.sleep(1L);
        producer.send(record, (recordMetadata, e) -> {
          System.out.println(JSONObject.toJSONString(recordMetadata));
          System.out.println("------------------ SEND CALLBACK  ------------------");
        });
      } catch (Exception e) {
        e.printStackTrace();
      }
    }

  }


  public static Properties initConfig() {
    Properties properties = new Properties();

    properties.setProperty(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092");
    properties.setProperty(ProducerConfig.ACKS_CONFIG, "all");
    properties.setProperty(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG,
        "org.apache.kafka.common.serialization.StringSerializer");
    properties.setProperty(ProducerConfig.RETRIES_CONFIG, "3");
    properties.setProperty(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG,
        "org.apache.kafka.common.serialization.StringSerializer");

    //可以","拼接拦截器链
    properties.setProperty(ProducerConfig.INTERCEPTOR_CLASSES_CONFIG, MyInterceptor.class.getName());
    return properties;
  }
}

```

##### 序列化接口

```
public interface Serializer<T> extends Closeable {

    /**
     * Configure this class.
     * @param configs configs in key/value pairs
     * @param isKey whether is for key or value
     */
    void configure(Map<String, ?> configs, boolean isKey);

    /**
     * Convert {@code data} into a byte array.
     *
     * @param topic topic associated with data
     * @param data typed data
     * @return serialized bytes
     */
    byte[] serialize(String topic, T data);

    /**
     * Close this serializer.
     *
     * This method must be idempotent as it may be called multiple times.
     */
    @Override
    void close();
}
```

#####  生产者拦截器

```
package demo;


import org.apache.kafka.clients.producer.ProducerInterceptor;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Map;

public class MyInterceptor implements ProducerInterceptor {

  private static final Logger LOGGER = LoggerFactory.getLogger(MyInterceptor.class);

  private int success = 0;

  private int fail = 0;

  @Override
  public ProducerRecord onSend(ProducerRecord producerRecord) {
    LOGGER.info("------------------ onSend call  ------------------");
    String newValue = "pre-" + producerRecord.value();
    return new ProducerRecord<>(producerRecord.topic(), producerRecord.partition(), producerRecord.timestamp(),
        producerRecord.key(), newValue, producerRecord.headers());
  }

  //消息被应答之前或者发送失败时候调用，优先于callback
  @Override
  public void onAcknowledgement(RecordMetadata recordMetadata, Exception e) {
    LOGGER.info("------------------ onAcknowledgement call ------------------");
    if (e == null) {
      success++;
    } else {
      fail++;
    }


  }

  @Override
  public void close() {
    LOGGER.info("------------------ close call ------------------");
    LOGGER.info("------------------ successRate:{} ------------------", ((double) success / (success + fail)));
  }

  @Override
  public void configure(Map<String, ?> map) {
    LOGGER.info("------------------ configure call ------------------");
  }
}
```

#### 消费者

一般有两种消费模式

1. 点对点
2. 广播(正则匹配主题也支持)

kafka中是通过`消费组`的概念来实现这两种情况的，同一个`主题`下，`同一个消费组`消费一条消息，`不同消费组`共享消息，`消费组`配置通过

`group.id`参数来实现。同时在消费者中也有`拦截器`的概念存在

##### 消费者代码

```
package demo;


import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Arrays;
import java.util.Properties;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

public class ConsumerTest {

  private static final Logger LOGGER = LoggerFactory.getLogger(MyInterceptor.class);

  private static ExecutorService executorService = Executors.newFixedThreadPool(4);

  public static final String TOPIC = "topic-demo";

  public static void main(String[] args) {
    //广播模式
    KafkaConsumer<String, String> consumer1_1 = new KafkaConsumer<String, String>(initConfig(1));
    KafkaConsumer<String, String> consumer1_2 = new KafkaConsumer<String, String>(initConfig(1));
    KafkaConsumer<String, String> consumer2 = new KafkaConsumer<String, String>(initConfig(2));
    KafkaConsumer<String, String> consumer3 = new KafkaConsumer<String, String>(initConfig(3));
    consumer1_1.subscribe(Arrays.asList(TOPIC));
    consumer1_2.subscribe(Arrays.asList(TOPIC));
    consumer2.subscribe(Arrays.asList(TOPIC));
    consumer3.subscribe(Arrays.asList(TOPIC));

    executorService.submit(() -> {
      while (true) {
        ConsumerRecords<String, String> consumerRecords1_1 = consumer1_1.poll(1000);
        for (ConsumerRecord<String, String> consumerRecord : consumerRecords1_1) {
          System.out.println("consumer_record1_1-" + consumerRecord.value());
        }
      }
    });

    executorService.submit(() -> {
      while (true) {
        ConsumerRecords<String, String> consumerRecords1_2 = consumer1_2.poll(1000);
        for (ConsumerRecord<String, String> consumerRecord : consumerRecords1_2) {
          System.out.println("consumer_record1_2-" + consumerRecord.value());
        }
      }
    });

    executorService.submit(() -> {
      while (true) {
        ConsumerRecords<String, String> consumerRecords2 = consumer2.poll(1000);
        for (ConsumerRecord<String, String> consumerRecord : consumerRecords2) {
          System.out.println("consumer_record2-" + consumerRecord.value());
        }
      }

    });

    executorService.submit(() -> {
      while (true) {
        ConsumerRecords<String, String> consumerRecords3 = consumer3.poll(1000);
        for (ConsumerRecord<String, String> consumerRecord : consumerRecords3) {
          System.out.println("consumer_record3-" + consumerRecord.value());
        }
      }
    });

  }

  public static Properties initConfig(Integer group) {
    Properties properties = new Properties();

    properties.setProperty(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092");
    properties.setProperty(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG,
        "org.apache.kafka.common.serialization.StringDeserializer");
    properties.setProperty(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG,
        "org.apache.kafka.common.serialization.StringDeserializer");
    properties.setProperty(ConsumerConfig.GROUP_ID_CONFIG, "consumer-group-" + group);

    //可以","拼接拦截器链
    properties.setProperty(ConsumerConfig.INTERCEPTOR_CLASSES_CONFIG, MyConsumerInterceptor.class.getName());
    return properties;
  }
}
```



##### 拦截器代码

```
package demo;

import org.apache.kafka.clients.consumer.ConsumerInterceptor;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Map;

public class MyConsumerInterceptor implements ConsumerInterceptor {

  private static final Logger LOGGER = LoggerFactory.getLogger(MyInterceptor.class);

  @Override
  public ConsumerRecords onConsume(ConsumerRecords consumerRecords) {
    LOGGER.info("------------------ consumerRecord ------------------", consumerRecords);
    return consumerRecords;
  }

  @Override
  public void close() {
    LOGGER.info("------------------ close call ------------------");

  }

  @Override
  public void onCommit(Map map) {
    LOGGER.info("------------------ onCommit call ------------------");
    LOGGER.info("------------------ Map:{} ------------------", map);


  }

  @Override
  public void configure(Map<String, ?> map) {
    LOGGER.info("------------------ configure call ------------------");
    LOGGER.info("------------------ configureMap:{} ------------------", map);
  }
}
```

上述消费者发送了4条消息，每个`消费组`都进行了消费，消费组`consumer-group-1`中有两个消费者，所以均摊消费

{F226029}

### 主题和分区

主题和分区是kafka中两个核心概念，是kafka提供伸缩性、水平扩展以及多副本机制保障高可用的关键

消息依次写入分区之中，每个分区保存一部分消息，分区支持在线增加和删除操作，提供伸缩性和水平扩展能力。同时为了保证`可靠性`采用了常见的`冗余副本`方式

![](/arterhuo/blog/blob/master/主题和分区.png)

​			                                                                          注：盗图侵删

###### 副本

副本分为`leader副本`和`folloer，`leader副本提供`读写`能力，`follower副本`根据配置从`leader副本`数据，同时如果`leader`副本宕机，就从`follower副本`中选举`leader`，leader选举由Zookeeper提供支持。

由于数据同步存在延迟，如果某些副本延迟过大，会导致大量数据丢失，所以kafka将`follow`副本分为两类

1. ISR(In-syn-replica)：在同步范围内的副本
2. OSR(out-of-syn-replica)：不在同步范围的副本

3. AR(All-replica) = ISR + OSR

同时由于副本的存在，对消费者可见的数据应该由副本的最低值`HW`决定(可配置)

![](/arterhuo/blog/blob/master/isr.png)



​			                                                                          注：盗图侵删

主题和分区是逻辑上的概念，避免文件过大，实际存储是以`LogSement`的形式存储

![](/arterhuo/blog/blob/master/逻辑概念.png)

`.log` ：文件保存了对应的数据

`.index`：偏移量索引，保存了相对的offset

`.timeindex`：时间戳索引，根据时间戳找到对应的偏移量，在定位数据(类似Mysql的聚簇索引和非聚簇索引)

其他文件：一些要删除、清理或者快照的数据

### 磁盘存储高性能的原因

1. 磁盘顺序存储
2. 页优化
3. Zero-Copy

![](/arterhuo/blog/blob/master/zero-copy1.png)

![](/arterhuo/blog/blob/master/zero-copy2.png)

​			                                                                          注：盗图侵删

### 参考资料

1. [芋道 Kafka 极简入门](http://www.iocoder.cn/Kafka/install/)
2. [Kafka消息序列化和反序列化（上）](https://blog.csdn.net/u013256816/article/details/78657982)
3. [Kafka消息序列化和反序列化（下)](https://blog.csdn.net/u013256816/article/details/78657995)
4. 《深入理解Kafka：核心设计与实践原理》
5. [Linux 中的零拷贝技术，第 1 部分](https://www.ibm.com/developerworks/cn/linux/l-cn-zerocopy1/)



