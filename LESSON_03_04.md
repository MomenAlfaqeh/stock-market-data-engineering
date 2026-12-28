# الدرس 3.4 | أول رسالة في Kafka

> أرقام الأسعار في هذا الدرس أمثلة اصطناعية للتدريب.

**النتيجة** أرسلنا لقطة AAPL من الدرس الثاني مرة واحدة إلى `stock-quotes`. قرأناها ضمن مجموعة ثم استرجعناها من القسم 0 والموضع 0. كانت نهاية السجل 1 قبل الإعادة وبعدها. لم نطلب سعرًا جديدًا من Finnhub.

**للتجربة على جهازك الآن** نفّذ الخطوة ١ ثم انتقل إلى ٥ و٦. الخطوات ٢ إلى ٤ توثّق التأسيس والإرسال الأول. إعادة تنفيذ الإرسال تضيف سجلًا جديدًا حتى لو استُخدم المفتاح نفسه.

## ١. جهّز جلسة PowerShell

افتح الطرفية في المجلد الذي يحتوي على [compose.yaml](compose.yaml). شغّل هذه الأوامر في النافذة نفسها.

```powershell
docker compose ps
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
```

- يعرض `ps` حالة الحاوية. إن كانت متوقفة، راجع [درس التشغيل](LESSON_03_03.md).
- يحفظ `$k` وسائط Docker المتكررة. يمرّرها PowerShell عند كتابة `docker @k`. ينفّذ `exec` أداة داخل الحاوية القائمة، ويتيح `-T` تمرير سطر من PowerShell دون طرفية تفاعلية.
- يحدد `-e` ذاكرة Java لأداة الأوامر المؤقتة بين 32 و96 MiB للـHeap. بقي حد الحاوية 768 MiB. شغّلنا الأدوات بالتتابع.
- يشير عنوان `$server` هنا إلى Kafka من داخل حاويته. لا نحتاج إلى تثبيت أدوات Kafka على Windows.
- يمرر `@show` خيارات العرض. نقرأ رسالة واحدة، وننتظر 15 ثانية عند غياب البيانات، ونطبع القسم والموضع والمفتاح مع القيمة.

## ٢. إنشاء الموضوع وفحصه

```powershell
docker @k /opt/kafka/bin/kafka-topics.sh --bootstrap-server $server --create --if-not-exists --topic $topic --partitions 1 --replication-factor 1
docker @k /opt/kafka/bin/kafka-topics.sh --bootstrap-server $server --describe --topic $topic
docker @k /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server $server --topic $topic --time latest
```

طلبنا قسمًا واحدًا ونسخة واحدة إجمالًا لأن لدينا وسيطًا واحدًا. يمنع `--if-not-exists` محاولة إنشاء موضوع موجود مجددًا. استخدم `--describe` للتأكد من خصائصه، فخيار الإنشاء لا يغيّر موضوعًا سابقًا.

ظهرت القيم `Partition: 0` و`Leader: 1` و`Replicas: 1` و`Isr: 1`. في هذا الوصف، الرقم 1 ضمن قائمة النسخ ومعها النسخ المتزامنة هو معرّف الوسيط الوحيد.

أعاد الأمر الأخير `stock-quotes:0:0` قبل أول إرسال. تُقرأ الأجزاء بالترتيب من اليسار إلى اليمين كاسم الموضوع ثم رقم القسم ثم موضع النهاية. عند إعادة الفحص بعد التجربة ستجد `stock-quotes:0:1` ما دام لم يصل سجل إضافي.

## ٣. إرسال رسالة واحدة باستخدام Console Producer

**تم تنفيذ هذه الخطوة بالفعل.** يعرض المقطع الأمر المستخدم بصيغة مختصرة لمن يبدأ بموضوع فارغ.

```powershell
$line = 'AAPL|{"symbol":"AAPL","price":182.50,"quote_time_utc":"2026-12-24T21:00:00+00:00"}'
$line | docker @k /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server $server --topic $topic --sync --reader-property parse.key=true --reader-property 'key.separator=|' --command-property acks=all
```

لدينا فاصلان متشابهان في الشكل. داخل النص يفصل `|` المفتاح `AAPL` عن قيمة JSON. خارج النص يمرر أنبوب PowerShell محتوى المتغير إلى أداة المنتج. تقرأ الأداة كل سطر كرسالة واحدة وتنتهي عند نهاية الإدخال. لا تضع JSON على عدة أسطر هنا.

تفعّل `parse.key=true` استخراج المفتاح. يحدد `key.separator` الفاصل. ينتظر `--sync` انتهاء الإرسال، ويطلب `acks=all` تأكيد النسخ المتزامنة المطلوبة. لدينا وسيط واحد فقط، لذلك لا توجد نسخة ثانية للحماية من فقدانه. عاد المنتج برمز 0 وتقدمت نهاية سجل القسم من 0 إلى 1.

## ٤. القراءة الأولى ضمن مجموعة

```powershell
docker @k /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server $server --topic $topic --group lesson34-reader --from-beginning @show
```

بدأت المجموعة الجديدة من أقدم سجل متاح إذ لم يكن لها موضع محفوظ. ظهرت الحقول التالية في سطر واحد.

```text
Partition:0    Offset:0    AAPL    {"symbol":"AAPL","price":182.50,"quote_time_utc":"2026-12-24T21:00:00+00:00"}
Processed a total of 1 messages
```

تُظهر `AAPL` قبل JSON مفتاح الرسالة. أما `symbol` فهو حقل داخل القيمة. بعد خروج الأداة تحققنا من الموضع المثبّت في الخطوة ٥.

عند تكرار أمر المجموعة نفسها، يأخذ Kafka موضع الاستئناف المحفوظ في الاعتبار. لا يعيد `--from-beginning` ضبط مجموعة موجودة. إذا لم تصل رسائل إضافية فقد تنتهي المهلة بلا رسائل. استخدم الخطوة ٦ لقراءة السجل الأول مباشرة.

## ٥. فحص موضع مجموعة الدرس

```powershell
docker @k /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server $server --describe --group lesson34-reader
```

| المؤشر | القيمة في تجربتنا | ماذا يعني؟ |
|---|---:|---|
| PARTITION | 0 | القسم الذي نقرأه |
| CURRENT-OFFSET | 1 | موضع استئناف المجموعة بعد معالجة الرسالة 0 |
| LOG-END-OFFSET | 1 | موضع نهاية السجل، أي الموضع التالي للإضافة هنا |
| LAG | 0 | الفرق بين النهاية وموضع الاستئناف يساوي صفرًا |

ظهرت عبارة `has no active members` لأن أداة القراءة خرجت بعد رسالة واحدة. يبقى الموضع المحفوظ قابلًا للفحص. لا يعني غياب قارئ نشط توقف الخادم.

## ٦. إعادة القراءة دون تغيير تقدم المجموعة

```powershell
docker @k /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server $server --topic $topic --partition 0 --offset 0 @show
docker @k /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server $server --topic $topic --time latest
docker @k /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server $server --describe --group lesson34-reader
```

اخترنا القسم والموضع يدويًا دون استخدام `--group lesson34-reader`. تكررت قراءة الرسالة 0، ونجحت مطابقة مفتاحها وقيمتها وقسمها وموضعها مع الأصل. بقيت النهاية 1، وموضع مجموعة الدرس 1، والتأخر 0. لم نستخدم أي أمر لإعادة ضبط المجموعة.

تنجح الإعادة ما دام السجل 0 محفوظًا. قد تتغير النتائج مع انتهاء الاحتفاظ أو وصول رسائل جديدة. الموضع عنوان داخل قسم، ولا يصلح عمومًا لعدّ جميع الرسائل.

## ٧. مراجعة الموارد

```powershell
docker compose stats --no-stream kafka
```

قبل التجربة بلغ استهلاك الحاوية 293.9 MiB. بعد انتهاء أدوات القراءة سجلنا 318.4 MiB من 768 MiB و3.30% للمعالج. هذه لقطات قياس للحاوية وليست أعلى استهلاك أثناء التشغيل. بقيت الخدمة تعمل.

**اختبار فهم** لو أرسلنا السطر نفسه مرة أخرى الآن، مع بقاء القسم دون أي كتابة أخرى، فسيحصل السجل التالي على الموضع 1 وتتقدم النهاية إلى 2. سيصبح التأخر 1 إلى أن تقرأ المجموعة الرسالة وتثبّت الموضع 2. لم ننفذ إرسالًا ثانيًا.

للتوسع راجع [دليل Apache Kafka السريع](https://kafka.apache.org/quickstart/) و[مواضع المستهلك](https://kafka.apache.org/44/javadoc/org/apache/kafka/clients/consumer/KafkaConsumer.html).
