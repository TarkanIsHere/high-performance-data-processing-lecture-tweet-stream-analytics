# Havayolu Tweetlerinde Duygu Analizi

[English](../README.md) · [Kaynak kodu](../src/) · [Docker servisleri](../compose.yaml)

Şubat 2015’te altı ABD havayolu hakkında yazılan 14.640 tweet içinde en fazla olumsuz tweeti **United** aldı. Olumsuz tweetlerin oranı ise **US Airways** için en yüksekti. Bu fark, şirketleri karşılaştırırken toplam tweet sayısının neden önemli olduğunu gösteriyor.

![Altı havayolunun olumsuz, nötr ve olumlu tweet oranları](sentiment.svg)

| Havayolu | Toplam | Olumsuz | Nötr | Olumlu | Olumsuz oranı |
| --- | ---: | ---: | ---: | ---: | ---: |
| US Airways | 2.913 | 2.263 | 381 | 269 | %77,69 |
| American | 2.759 | 1.960 | 463 | 336 | %71,04 |
| United | 3.822 | 2.633 | 697 | 492 | %68,89 |
| Southwest | 2.420 | 1.186 | 664 | 570 | %49,01 |
| Delta | 2.222 | 955 | 723 | 544 | %42,98 |
| Virgin America | 504 | 181 | 171 | 152 | %35,91 |

Bu değerler CSV’deki hazır duygu etiketlerinden hesaplandı. Oranlar yalnızca bu örneklemdeki tweetleri temsil eder.

## Bilgisayarınızda deneyin

1. Depo kökünde `mkdir -p local-only` komutunu çalıştırın.
2. [Twitter US Airline Sentiment](https://www.kaggle.com/datasets/crowdflower/twitter-airline-sentiment) arşivinden `Tweets.csv` dosyasını çıkarıp `local-only/Tweets.csv` konumuna koyun.
3. Tabloyu Python 3 ile doğrulamak için `python3 scripts/summary.py` komutunu çalıştırın. Ek paket veya Twitter API anahtarı gerekmez.

### Geçmiş veriler

Bash ve Docker Compose v2 veya üstü gerekir. Komutları proje kökünde çalıştırın.

```bash
docker compose config --quiet
./scripts/batch.sh
```

Betik CSV’yi HDFS’e yükler ve [Hive tablolarını](../infra/hive/tables.sql) oluşturur. [Spark işi](../src/batch/batch_sentiment_analysis.py) her havayolunun olumsuz tweet sayısını toplam tweet sayısına böler. Sonuçları Parquet biçiminde önceki çıktıların üzerine yazar. Çok satırlı tweetler nedeniyle Hive’ın satır bazlı okuduğu kayıtlar CSV özetinden farklı olabilir.

```bash
docker compose exec -T hive-server beeline -u jdbc:hive2://localhost:10000 -e '
  SELECT * FROM batch_airline_sentiment ORDER BY negative_ratio DESC;'
```

### Anlık uyarılar

[Kafka üreticisi](../src/producer/producer.py) CSV satırlarını 50–200 milisaniye aralıklarla yayınlar. [Flink](../src/streaming/twitter_stream_processor.py) her olumsuz tweet için TaskManager loglarına bir uyarı yazar. Akış tablosu bu sürümde boş kalır.

```bash
./scripts/stream.sh
./scripts/alerts.sh
```

[Flink panelinde](http://localhost:8083) işin durumunu kontrol edin. İlk kurulumda bağımlılıkların indirilmesi birkaç dakika sürebilir. Gerekirse `docker compose logs flink-job-submitter flink-taskmanager` komutuyla kurulum loglarını inceleyin.

CSV bitince üretici durur. Aynı konuyu yeniden kullanırsanız bazı kayıtlar tekrarlanabilir. Loglar tweet metni ve kimliği içerebilir. Log takibinden Ctrl+C ile çıkın ve servisleri `docker compose down` komutuyla durdurun. HDFS dosyaları `local-only/hdfs/` dizininde kalır.

## Yerel dosyalar

Veri setini ve özel belgeleri Git’in yok saydığı `local-only/` altında saklayın. Klonladıktan sonra `git config --local core.hooksPath .githooks` komutuyla [commit öncesi denetimi](../.githooks/pre-commit) etkinleştirebilirsiniz.

Docker altyapısı [Big Data Europe Hadoop/Spark Workbench](https://github.com/big-data-europe/docker-hadoop-spark-workbench) projesinden uyarlanmıştır.
