# الدرس 3.3 | تشغيل Kafka وقياس الموارد

> أرقام الأسعار في هذا الدرس أمثلة اصطناعية للتدريب.

نفّذنا الخطوات من PowerShell في مجلد [compose.yaml](compose.yaml). عند العودة للمشروع ابدأ بالخطوة ٣ إذا كان Docker Desktop يعمل. إذا كانت الحاوية تعمل أصلًا، يكفي فحصها من الخطوة ٤.

## ١. فحص الجهاز وبدء المحرك

```powershell
docker compose config --quiet
$LASTEXITCODE
docker desktop start --timeout 120
docker desktop status
docker info --format '{{.ServerVersion}} {{.OSType}}'
```

يشير الرمز 0 إلى قبول Compose للملف. ينتظر أمر البدء حتى 120 ثانية. إذا ظهر `starting` انتظر حتى تظهر `running`. حصلنا من المحرك على `29.2.0 linux`، أي أن المحرك يستجيب ويشغّل حاويات Linux.

كان المتاح في Windows قبل التشغيل 3.29 GiB من إجمالي 15.34 GiB، وبلغ استخدام المعالج 6%. أثناء بدء Docker سجّلنا 0.99 GiB و40%، ثم 0.87 GiB و16% بعد تنزيل الصورة. هذه قياسات للجهاز بأكمله وتتأثر بكل التطبيقات وذاكرة التخزين المؤقت.

لهذا خفّضنا حد الحاوية إلى `768m`، وحددنا `KAFKA_HEAP_OPTS` بالقيم `-Xms128m -Xmx320m`. بقي `cpus: 1.0`. لا تشمل حدود الحاوية كل موارد Docker Desktop أو WSL. لم نغيّر إعدادات النظام العامة.

## ٢. تنزيل الصورة عند أول استخدام

```powershell
docker compose --progress quiet pull kafka
docker image inspect apache/kafka:4.4.0 --format '{{.Os}} {{.Architecture}}'
```

يقرأ Compose اسم الصورة من تعريف الخدمة وينزّلها. يقلل الخيار `--progress quiet` رسائل تقدم التنزيل. تحققنا من `linux amd64`. وجود الصورة يعني توفر ملفات التشغيل فقط.

## ٣. تشغيل الخدمة

```powershell
docker compose config --quiet
docker compose up -d --no-deps --pull never kafka
docker compose ps -a
docker compose logs --tail 20 kafka
```

يطبّق `up` الإعدادات. يترك `-d` الخدمة في الخلفية. يقتصر `--no-deps` على الخدمة المطلوبة، ويستخدم `--pull never` الصورة الموجودة محليًا. إذا غابت الصورة ارجع إلى الخطوة ٢.

أنشأ Compose الشبكة `stock-market-lab_default` ووحدة التخزين `stock-market-lab_kafka-data` والحاوية `stock-market-lab-kafka-1`. ظهر المنفذ `127.0.0.1:9092->9092/tcp`. بعد ظهور الحالة `Up` احتاج Kafka وقتًا إضافيًا قبل تسجيل `Kafka Server started`.

## ٤. اختبار الاتصال وجاهزية Kafka

اختبرنا اتصال TCP من Windows. يمكنك تكراره من PowerShell بالأمر المختصر التالي.

```powershell
Test-NetConnection -ComputerName 127.0.0.1 -Port 9092 -InformationLevel Quiet
```

تعني `True` أن المنفذ يستقبل الاتصال. لاختبار استجابة بروتوكول Kafka نفّذ أمر قراءة بيانات KRaft داخل الحاوية.

```powershell
docker compose exec -T -e KAFKA_HEAP_OPTS="-Xms32m -Xmx96m" kafka /opt/kafka/bin/kafka-metadata-quorum.sh --bootstrap-server 127.0.0.1:9092 describe --status
```

يشغّل `exec` أداة مؤقتة داخل الحاوية. يخص حد 96 MiB ذاكرة Java للأداة وحدها. يحدد `--bootstrap-server` عنوان الاتصال الأول، ويطلب `describe --status` حالة إدارة المجموعة. لا ينشئ هذا الاختبار موضوعًا.

| المؤشر | قبل الإيقاف | بعد إعادة التشغيل |
|---|---|---|
| اتصال Windows | ناجح | ناجح |
| ClusterId | `dT1xNt9AQcmDO68Dr5M8kg` | نفس المعرّف |
| LeaderId | 1 | 1 |
| LeaderEpoch | 1 | 2 |
| HighWatermark | 37 | 147 |

تغيّر رقم فترة القيادة بعد انتخاب القائد مجددًا. يرتبط `HighWatermark` هنا بسجل بيانات KRaft الوصفية. لا يعبّر عن عدد أسعار الأسهم. اختبار بقاء رسائل المستخدم يتطلب إنشاء موضوع وكتابة رسائل في درس لاحق.

## ٥. مراقبة RAM وCPU

```powershell
docker compose stats --no-stream kafka
docker compose stats kafka
```

يعرض الأول لقطة واحدة والثاني يتابع التغيرات. اضغط `Ctrl+C` لإنهاء العرض مع استمرار عمل Kafka. لقياس موارد Windows في نافذة أخرى استخدم ما يلي.

```powershell
(Get-CimInstance Win32_PerfFormattedData_PerfOS_Memory).AvailableMBytes
(Get-CimInstance Win32_PerfFormattedData_PerfOS_Processor -Filter "Name='_Total'").PercentProcessorTime
```

سجّلنا العينات التالية بعد عودة الخدمة دون تدفق أسعار. كل صف يجمع قراءات متقاربة زمنيًا من Docker وWindows.

| الوقت المحلي | ذاكرة Kafka بالـ MiB | CPU الحاوية | ذاكرة Windows المتاحة بالـ MiB | CPU الجهاز |
|---|---:|---:|---:|---:|
| 14:29:59 | 289.7 | 4.50% | 1238 | 8% |
| 14:30:03 | 288.7 | 4.30% | 1329 | 15% |
| 14:30:07 | 290.0 | 8.50% | 1288 | 7% |
| 14:30:11 | 289.3 | 2.68% | 1342 | 4% |

متوسط الحاوية نحو 289.4 MiB و5% من معالج منطقي واحد. تختلف نسبة Docker عن نسبة Windows المحسوبة للجهاز ككل. وصلت قراءة CPU الحاوية إلى 105.07% لحظيًا أثناء الإقلاع. تسمح نافذة القياس القصيرة بتذبذب حول حصة معالج واحد.

انخفض المتاح في Windows في إحدى القراءات إلى 460 MiB. تجنّب تشغيل خدمات إضافية خلال هذا التدريب. إذا أصبح الجهاز بطيئًا، أوقف Kafka بعد التمرين. قد تظل بعض ذاكرة Docker وWSL مستخدمة بعد إيقاف الحاوية.

## ٦. الإيقاف والعودة

```powershell
docker compose stop -t 30 kafka
docker compose ps -a
docker compose start kafka
```

يعطي الإيقاف الحاوية مهلة تصل إلى 30 ثانية. ظهر رمز 143 بعد أمر الإيقاف المقصود، وكان `OOMKilled=false`. أعاد `start` تشغيل الحاوية نفسها. بعد الإقلاع أعد اختبار الخطوة ٤. إذا عدّلت ملف Compose، استخدم `up -d` لتطبيق التغييرات.

المراجع [تشغيل Compose](https://docs.docker.com/reference/cli/docker/compose/up/) و[قياس الموارد](https://docs.docker.com/reference/cli/docker/container/stats/) و[فحص KRaft](https://kafka.apache.org/44/operations/kraft/).
