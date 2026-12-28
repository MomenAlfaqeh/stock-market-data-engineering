# الدرس 3.5 | من Finnhub إلى Kafka عبر Python

> أرقام الأسعار في هذا الدرس أمثلة اصطناعية للتدريب.

نفترض وصول لقطة MSFT بسعر 410.50 وتوقيت 2026-12-24 21:00 UTC، ثم تحققنا منها بقراءة مستقلة من Kafka عند القسم 0 والموضع 1.  لإعادة الفحص من دون إرسال، استخدم الخطوتين ٢ و٥.

## حل تمرين الدرس 3.4

نفترض أن القسم يحتوي على المواضع 0 إلى 3 وأن المجموعة ثبّتت الموضع 1 بعد قراءة AAPL فقط.

1. نهاية السجل تساوي **4** لأن آخر رسالة في المثال عند الموضع 3.
2. موضع المجموعة يظل **1** لأن المنتج يضيف رسائل ولا يغيّر تقدم القارئ.
3. التأخر يساوي **3**، وهو الفرق بين 4 و1. تمثل هذه المواضع MSFT وTSLA وNVDA في التمرين.
4. عند الاستئناف ستقرأ المجموعة **MSFT** من الموضع 1، وهو أول موضع لم تعالجه.
5. يمكن قراءة **AAPL** مجددًا باختيار القسم 0 والموضع 0 يدويًا ما دامت الرسالة محفوظة. لا يحتاج ذلك إلى إرسال آخر أو إعادة ضبط موضع المجموعة.

في التطبيق الفعلي أضفنا MSFT فقط. لم نرسل أسعار التمرين الافتراضية.

## ١. بيئة صغيرة ومعزولة

شغّل الأوامر من PowerShell داخل مجلد المشروع. أنشأنا البيئة وثبّتنا [المكتبة](requirements.txt) بالفعل. عند إعداد نسخة جديدة من المجلد استخدم الأوامر التالية.

```powershell
python -m venv .venv
.\.venv\Scripts\python.exe -m pip install --only-binary=:all: -r requirements.txt
.\.venv\Scripts\python.exe -m pip check
```

استدعاء Python من مسار البيئة يختار مكتبات المشروع مباشرة دون الحاجة إلى تفعيل سكربت PowerShell. استخدمنا Python 3.11.9 ونسخة `confluent-kafka==2.16.2`. اسم الحزمة في pip فيه شرطة، واسمها في الاستيراد `confluent_kafka` بشرطة سفلية.

## ٢. تحقق قبل طلب السعر

```powershell
.\.venv\Scripts\python.exe -B -m unittest -v
.\.venv\Scripts\python.exe -B .\producer.py --check
```

نجحت الاختبارات العشرون، منها ثمانية في [test_producer.py](test_producer.py). تختبر طلبًا واحدًا، وتحويل المفتاح والقيمة إلى بايتات، وتأكيد التسليم، ورفض الحالات التي لا تصلح للإرسال. لا تستدعي الاختبارات Finnhub الحقيقي. فحص `--check` يتصل بـKafka المحلي ويتحقق من الموضوع وقائد القسم دون طلب مفتاح أو كتابة رسالة. ظهرت لدينا `Kafka ready: stock-quotes`.

## ٣. تتبّع البيانات في [producer.py](producer.py)

ابدأ بالدالة `main` واقرأها بالترتيب. ينشئ `Producer(CONFIG)` عميلًا على Windows، ثم تفحص `check_topic` بيانات Kafka الوصفية. يعمل الخادم في Docker ويستمع على `127.0.0.1:9092`. إذا تعذر الوصول إليه، افحص `docker compose ps` وراجع الدرس 3.3.

```python
raw = fetch_quote(symbol, read_api_key())
event = normalize_quote(symbol, raw)
partition, offset = publish(producer, event)
```

تقرأ [دالة الجلب](fetch_quote.py) المفتاح من متغير البيئة أو الإدخال المخفي، ثم تطلب لقطة واحدة. تتحقق [دالة التحويل](quote.py) من السعر والوقت وتعيد قاموسًا بالحقول الثلاثة. يرسل المنتج القاموس بعد تحويله إلى JSON. لا يمر المفتاح السري إلى دالة النشر.

### كيف تصبح الرسالة قابلة للإرسال؟

```python
key = event["symbol"].encode("utf-8")
value = json.dumps(event, separators=(",", ":"), allow_nan=False).encode("utf-8")
```

يحصل Kafka على مفتاح مستقل مثل `b"MSFT"` وقيمة مستقلة من بايتات JSON. لا حاجة إلى الفاصل `|` لأننا نمرر `key` و`value` مباشرة إلى المكتبة. يحذف `separators` المسافات الزائدة، ويرفض `allow_nan=False` القيم العددية الخاصة غير الصالحة في JSON القياسي.

### كيف نعرف أن الرسالة وصلت؟

```python
producer.produce(TOPIC, key=key, value=value, on_delivery=on_delivery)
pending = producer.flush(15)
```

تضع `produce` الرسالة في قائمة انتظار محلية. تنتظر `flush` حتى 15 ثانية وتسمح باستدعاء دالة تقرير التسليم. إذا بقيت رسالة في الانتظار أو غاب التقرير أو جاء خطأ، يرجع البرنامج برمز 1. عند النجاح يأخذ رقم القسم والموضع من تقرير الوسيط. الانتظار في نهاية تشغيل يرسل رسالة واحدة مناسب هنا. في التدفق المستمر نتجنب الانتظار بعد كل رسالة.

| الإعداد | أثره في التجربة |
|---|---|
| `acks=all` | انتظار تأكيد النسخ المتزامنة المطلوبة. لدينا وسيط وحيد. |
| `enable.idempotence=True` | يحمي من تكرار الرسالة بسبب إعادة المحاولة الداخلية للمنتج. تشغيل البرنامج مرة جديدة يرسل سجلًا جديدًا. |
| `message.timeout.ms=12000` | يحد وقت تسليم الرسالة داخل المكتبة. افحص السجل قبل إعادة المحاولة عند الغموض. |
| `queue.buffering.max.kbytes=1024` | سقف حجم الرسائل المنتظرة نحو 1 MiB. لا يحد إجمالي ذاكرة Python. |
| `allow.auto.create.topics=False` | لا ننشئ موضوعًا بطريق الخطأ. |

## ٤. تشغيل طلب حقيقي إضافي عند الحاجة فقط

```powershell
.\.venv\Scripts\python.exe -B .\producer.py MSFT
$LASTEXITCODE
```

الصق المفتاح عند ظهور `Finnhub API key (hidden)` فقط. لا تحفظه في ملفات الكود. تظهر `Finnhub` عند نجاح الجلب والتحويل، وتظهر `Delivered` عند وصول تأكيد التسليم. وقت اللقطة من المصدر قد يسبق وقت التشغيل. تكرار السعر مع نفس التوقيت ممكن إذا لم تتوفر لقطة أحدث.

## ٥. التحقق من الرسالة الأصلية دون كتابة إضافية

هذه أوامر قراءة فقط. نفّذها بالتتابع لتقليل استهلاك الذاكرة. عنوان الخادم هنا داخل الحاوية. مررنا حد ذاكرة أصغر لأدوات Java المؤقتة.

```powershell
$k = @('compose', 'exec', '-T', '-e', 'KAFKA_HEAP_OPTS=-Xms32m -Xmx96m', 'kafka')
$server = '127.0.0.1:9092'
$topic = 'stock-quotes'
$show = @(
  '--max-messages', '1',
  '--timeout-ms', '15000',
  '--formatter-property', 'print.partition=true',
  '--formatter-property', 'print.offset=true',
  '--formatter-property', 'print.key=true'
)
docker @k /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server $server --topic $topic --partition 0 --offset 1 @show
docker @k /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server $server --describe --group lesson34-reader
docker compose stats --no-stream kafka
```

أعادت القراءة المستقلة السطر التالي. إذا اختبرت إرسالًا لاحقًا فاختر رقم القسم والموضع المحددين في تقرير التسليم الجديد.

```text
Partition:0    Offset:1    MSFT    {"symbol":"MSFT","price":410.50,"quote_time_utc":"2026-12-24T21:00:00+00:00"}
```

| قياس مجموعة lesson34-reader | قبل إرسال MSFT | بعد الإرسال والقراءة اليدوية |
|---|---:|---:|
| موضع الاستئناف | 1 | 1 |
| نهاية السجل | 1 | 2 |
| التأخر | 0 | 1 |

قرأنا الرسالة يدويًا دون تشغيل المجموعة نفسها، ولذلك بقيت جاهزة للقراءة من الموضع 1. لا نحتاج إلى تصفير التأخر هنا.

قِيس استهلاك حاوية Kafka بعد الفحص عند 321.5 MiB من 768 MiB و3.73% للمعالج. لم نضف حاوية جديدة أو حلقة تعمل باستمرار. لا تشمل هذه الأرقام استهلاك Python أو Windows.

للمراجعة [دليل منتج Python من Confluent](https://docs.confluent.io/kafka-clients/python/current/overview.html) و[توثيق Finnhub](https://finnhub.io/docs/api).
