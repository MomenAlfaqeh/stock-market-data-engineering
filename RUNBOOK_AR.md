# دليل تشغيل مشروع الأسهم

## ابدأ من هنا

1. افتح لوحة النتائج `runtime/dashboard.html` بعد أول تشغيل عبر المتصفح. تعمل دون أي خدمة. ستجد `runtime/gold_latest.csv` و`runtime/gold_daily.csv` بجانبها.
2. افتح PowerShell داخل مجلد المشروع. الأوامر التالية بدائل. اختر أمرًا واحدًا حسب المهمة.

| المهمة | الأمر |
|---|---|
| تحديث التقارير من البيانات الموجودة | `.\run.ps1` |
| نفس الدفعة بواسطة Airflow | `.\run.ps1 -Airflow` |
| طلب لقطة جديدة لكل رمز ثم تنفيذ الدفعة | `.\run.ps1 -Symbols 'AAPL,MSFT' -Airflow` |
| فحص الملفات وإعادة ملء ما ينقص من السجل المحتفظ به | `.\run.ps1 -Replay` |
| التحقق فقط من النتائج المحلية | `.\.venv\Scripts\python.exe -B verify.py` |
| عرض استهلاك الخدمات | `docker compose stats --no-stream` |
| إيقاف خدمات المشروع لتخفيف الحمل | `docker compose stop kafka minio` |

المسار الافتراضي لا يطلب بيانات جديدة ولا يتصل بـSnowflake. تتجدد صفحة HTML المفتوحة كل دقيقتين من الملف المحلي. تجنّب تشغيل دفعتين بالتوازي على ملف DuckDB نفسه. إذا منعت سياسة Windows تشغيل سكربت PowerShell، استخدم الأوامر الفردية في القسم التالي من دون تغيير سياسة الجهاز.

## نسخة جديدة على جهاز آخر

استخدم مسارًا قصيرًا مثل `C:\dev\stock-market` مع Python 3.11 بنظام 64 بت وDocker Desktop لحاويات Linux وDocker Compose. لا تنقل مجلد البيئة أو ملف السر بين الأجهزة. إذا نقلت المجلد، نفّذ `python powerbi\rebind.py` بعد إغلاق Power BI لتحديث مسار CSV في النموذج. نفّذ هذه الخطوة بعد توليد ملفات Gold عند استخدام تقرير CSV.

على بيئة Docker جديدة تمامًا، شغّل `.\run.ps1 -Setup -Sample` لإنشاء البيئة وتثبيت الاعتماديات وتحميل [ثماني لقطات اصطناعية](examples/captured.json) وتكوين أول تقرير. نرفض إدخال العينة إذا كان القسم قد استقبل بيانات سابقة. لا تنفّذ هذا على النسخة العاملة بالفعل. يمكنك اختيار `-Symbols 'AAPL,MSFT'` بدل `-Sample` لطلب بيانات من [Finnhub](https://finnhub.io/dashboard) بمفتاحك. ألصق المفتاح في خانة الإدخال المخفي فقط.

المنافذ المحلية هي 9092 لـKafka و19000 لاتصال MinIO و19001 لواجهته. يعمل المشروع محليًا بصلاحيات مختبرية. يحفظ `init_local.py` سرًا عشوائيًا في `.local/minio_password`. لا تشاركه ولا تضفه إلى Git أو حزمة التسليم. يستخدم المشروع حساب MinIO المحلي `stocklab`. تظل خدمات التخزين متاحة بعد انتهاء الدفعة، وتبقى البيانات في وحدات Docker المسماة. لا تستخدم `down -v` مع بيانات تريد الاحتفاظ بها.

## المراحل 4 إلى 8

### 4. من Kafka إلى MinIO

يتأكد [capture.py](capture.py) من وجود الموضوع ذي القسم الواحد. يستخدم [sink.py](sink.py) مجموعة `minio-quotes-v1` المستقلة عن مجموعات الدروس. يتوقف عند نهاية السجل التي قرأها عند بدء الدفعة. الرسائل اللاحقة تلحق بالدفعة التالية.

تكتب [وحدة التخزين](pipeline/storage.py) ملف JSON لكل سجل في حاوية التخزين `stock-lab-raw`. يبدأ المسار مثل `quotes/v1/date=2026-12-24/partition=0/` ويُسمّى الملف برقم الموضع. تعاد قراءة البايتات قبل التثبيت اليدوي. عند إعادة المحاولة نفحص الملف الموجود، ونوقف المعالجة إذا تغيّر محتواه. يفترض هذا التصميم موضوعًا واحدًا مستمر الهوية ونسخة واحدة من مستهلك التخزين. عند إعادة إنشاء Kafka من الصفر اعزل بياناته عن مخزن الموضوع السابق حتى لا تتعارض المواضع.

هذه أوامر المراحل المنفردة بعد تثبيت الاعتماديات. يبدأ المسار من السجل الموجود.

```powershell
$py = '.\.venv\Scripts\python.exe'
& $py init_local.py
docker compose up -d --wait kafka minio
& $py capture.py
& $py sink.py
& $py -m pipeline.batch load
& $py -m pipeline.batch build
& $py -m pipeline.batch export
& $py verify.py
```

### 5. مستودع البيانات

يقرأ [التحميل](pipeline/batch.py) ملفات MinIO على دفعات من 250 سجلًا ويفحص المسارات. يدمجها باستخدام `MERGE` على مفتاح `topic:partition:offset` في `raw.stock_quotes`. تمنع إعادة المحاولة إنشاء صف ثانٍ لنفس رسالة Kafka. يرفض الكود التعارض بدل الكتابة فوقه. يقرأ الدرس كامل مخزن الملفات في كل تشغيل، وهو مناسب لحجم المختبر.

قاعدة البيانات التي اختبرناها هي `runtime/stocks.duckdb`. أعددنا أيضًا [مسار Snowflake الاختياري](snowflake/README.md) دون تشغيله سحابيًا. لا تضع مفتاحًا في ملف المشروع. حفظ النتائج المحلية منفصل عن حساب Snowflake.

### 6. نماذج dbt

| النموذج | المفتاح أو مستوى التفصيل | الوظيفة |
|---|---|---|
| [Bronze](warehouse/models/bronze/bronze_quotes.sql) | رسالة Kafka | توحيد رمز السهم وتحويل وقت المصدر |
| [Silver](warehouse/models/silver/silver_quotes.sql) | رمز ووقت مصدر | الاحتفاظ بالموضع الأحدث عند تكرار اللقطة |
| [Gold Latest](warehouse/models/gold/gold_latest.sql) | سهم | آخر سعر والسابق ونسبة الفرق وعدد اللقطات |
| [Gold Daily](warehouse/models/gold/gold_daily.sql) | سهم ويوم UTC | أول وأعلى وأدنى وآخر سعر مرصود |

نسبة التغير تقارن لقطتين متعاقبتين للسهم نفسه. عندما تتوفر لقطة واحدة يظهر الحقل فارغًا. لا تمثّل أسعار اليوم شموع البورصة الرسمية، ولا يجوز استنتاج عدد الصفقات أو حجم التداول من عدد اللقطات. لا يحتوي عقد الرسالة الحالي على حجم التداول.

### 7. التشغيل التلقائي أثناء التداول

يشغّل Windows المهمة `StockLab-Airflow-Hourly` بحسابك العادي عند تسجيل الدخول وبقاء الجهاز مستيقظًا. لا يلزم فتح المتصفح أو PowerShell. تتولى [بوابة التوقيت](hourly.py) فحص التقويم المحلي قبل بدء Docker. تستخدم المهمة المواعيد من 13:30 إلى 20:30 UTC من الاثنين إلى الجمعة لتغطية التوقيتين الصيفي والشتوي. قد يسبق أول فحص أول جلب بساعة. لا يستهلك الفحص المستبعد طلب Finnhub.

بحسب [تقويم السوق](https://www.nyse.com/trade/hours-calendars)، تبدأ الطلبات عند 09:30 بتوقيت نيويورك وتتكرر كل ساعة حتى 15:30، أي 7 دفعات و28 طلب أسعار في اليوم العادي. آخر دفعة في يوم الإغلاق عند 13:00 تكون 12:30. يتولى `zoneinfo` التوقيت الصيفي و`holidays` العطلات وأنصاف الأيام المعروفة. هذا تقويم محلي لا يرصد التعليق الطارئ للتداول. لا تُعوّض الساعات الفائتة. يسمح المشغّل بتأخر بدء الجلب حتى 15 دقيقة، ويرفض التداخل وإعادة دفعة نجحت في الساعة نفسها.

تبدأ حاوية Airflow عند الحاجة. ينفّذ [DAG](orchestration/dags/stocks.py) خمس مهام بالتتابع عبر `airflow dags test stock_batch` وقاعدة تشغيل SQLite مؤقتة، دون خادم أو مجدول Airflow دائم. في التشغيل الآلي يتحقق من أسعار AAPL وMSFT وTSLA وNVDA ثم ينشرها إلى Kafka، ويحفظها في MinIO، ويدمجها في DuckDB، ويشغّل dbt واختباراته، ويصدر CSV وHTML. يتحقق المشغّل بعد ذلك من تطابق البيانات. تتوقف الخدمات التي بدأها التشغيل وتظل الخدمات التي كانت تعمل مسبقًا كما هي. يبقى Docker Desktop متاحًا لباقي مشاريعك. في التشغيل اليدوي عبر `run.ps1 -Airflow` ينفّذ Windows خطوتي الجلب والتخزين ثم ينفّذ Airflow المهام الثلاث الباقية.

#### أوامر الإدارة من مجلد المشروع

| الهدف | أمر PowerShell |
|---|---|
| متابعة آخر عمليات التشغيل بتوقيت UTC | `Get-Content .\runtime\hourly.log -Tail 12` |
| عرض تفاصيل آخر دفعة وتحري الأخطاء | `Get-Content .\runtime\hourly-details.log -Tail 40` |
| عرض موعد فحص Windows التالي | `Get-ScheduledTaskInfo -TaskName StockLab-Airflow-Hourly` |
| اختبار الدفعة بالبيانات المخزنة دون طلب أسعار | `.\.venv\Scripts\python.exe -B hourly.py --check` |
| إيقاف الجدولة مؤقتًا | `Disable-ScheduledTask -TaskName StockLab-Airflow-Hourly` |
| استئنافها | `Enable-ScheduledTask -TaskName StockLab-Airflow-Hourly` |
| حفظ المفتاح أول مرة أو استبداله | `.\.venv\Scripts\python.exe -B stock_key.py setup` |
| التحقق من وجوده دون عرضه | `.\.venv\Scripts\python.exe -B stock_key.py status` |
| حذف المفتاح بعد إيقاف المهمة | `.\.venv\Scripts\python.exe -B stock_key.py remove` |
| إلغاء التسجيل نهائيًا | `Unregister-ScheduledTask -TaskName StockLab-Airflow-Hourly` |

تعني `SKIP` أن الفحص لم يتطلب تحديثًا. تعني `SUCCESS check` نجاح الاختبار بالبيانات المحفوظة و`SUCCESS hourly` اكتمال دفعة الأسعار المجدولة والتحقق منها. عند ظهور `FAILED` راجع التفاصيل. قد يعيد المصدر سعرًا مكررًا، لذلك تعرض اللوحة توقيت اللقطة منفصلًا عن توقيت إنشائها.

#### تفعيل الجدولة على نسخة جديدة

بعد التشغيل الأول وتثبيت متطلبات المشروع وبناء البيانات الأولية، نفّذ هذه الأوامر مرة واحدة في حساب Windows الذي سيشغّل المهمة.

```powershell
docker compose -f compose.yaml -f compose.airflow.yaml build airflow
.\.venv\Scripts\python.exe -B stock_key.py setup
.\.venv\Scripts\python.exe -B hourly.py --check
.\install_schedule.ps1
```

يتحقق الإعداد بطلب AAPL واحد ويحفظ المفتاح في مدير بيانات اعتماد Windows باسم `StockMarketLab/Finnhub`. يمر المفتاح إلى حاوية Airflow عبر الإدخال القياسي ويُقرأ من الذاكرة المؤقتة ثم يُحذف الملف. لا تكتبه في سطر الأوامر أو ملفات المشروع. يستخدم التشغيل اليدوي مع `-Symbols` المفتاح المحفوظ أيضًا ما لم تضبط `FINNHUB_API_KEY` يدويًا. عند نقل المجلد ألغِ تسجيل المهمة القديمة ثم سجّلها من المسار الجديد.

### 8. Power BI

#### التقرير المتجدد

افتح [Stocks Live](powerbi/Live/Stocks%20Live.pbip). ينشر `hourly.py` و`run.ps1 -Airflow` النتائج محليًا بعد اكتمال Airflow ومطابقة البيانات بواسطة `verify.py`. ينتظر التشغيل المجدول توقف الحاويات التي بدأها قبل النشر. لا يحتاج إلى تشغيل Power BI Desktop في الخلفية. يستخدم التقرير DirectQuery، فتقرأ الصفحة النشطة البيانات من LocalDB دوريًا، وتجد آخر نشر ناجح عند إعادة فتح التقرير. لا تؤدي إعادة قراءة الصفحة إلى أي اتصال بـ Finnhub.

تقرأ صفحة «آخر الأسعار» النشطة نتائج LocalDB كل دقيقة، بينما يظل جلب الأسعار من Finnhub كل ساعة أثناء التداول. تعرّف على وقت نشر الدفعة من عمود `Published UTC` في جدول آخر الأسعار. يعرض `quoted_at` وقت السعر من Finnhub وقد يظل ثابتًا بين دفعتين. قد تتغير ساعة النشر مع بقاء السعر نفسه.

يستخدم [الناشر](powerbi/publish.ps1) معرّف التصدير في `runtime/airflow.done` ويمرّر جدولي Gold كمعاملات إلى [معاملة SQL](powerbi/publish.sql). يتحقق من عدد الصفوف ومجموع اللقطات لكل رمز قبل اعتماد التغيير. إذا فشل النشر تبقى اللقطة السابقة في التقرير. ابحث عن `SUCCESS Power BI LocalDB` في `runtime/hourly.log`. لمعالجة عطل بعد إصلاح السبب أعد تشغيل `.\.venv\Scripts\python.exe -B hourly.py --check` دون جلب أسعار جديدة. تشغيل Airflow الخام داخل الحاوية وحدها لا يستدعي خطوة النشر على Windows.

على جهاز جديد ثبّت [Power BI Desktop](https://learn.microsoft.com/en-us/power-bi/fundamentals/desktop-get-the-desktop) و[Microsoft SQL Server 2022 Express LocalDB](https://learn.microsoft.com/en-us/sql/database-engine/configure-windows/sql-server-express-localdb). بعد تهيئة مشروع الأسهم وبناء صورة Airflow، نفّذ من مجلد المشروع في حساب Windows الذي سيشغّل المهمة.

```powershell
powershell.exe -NoProfile -File .\powerbi\setup_localdb.ps1
.\.venv\Scripts\python.exe -B hourly.py --check
Start-Process '.\powerbi\Live\Stocks Live.pbip'
```

عند طلب بيانات الاتصال لأول مرة، اختر Windows ثم Use my current credentials للمصدر `(localdb)\StockLabBI` وقاعدة `StockLabGold`. لا يحتاج هذا الاتصال إلى مفتاح Finnhub أو حساب سحابي. تتولى [ميزة التحديث التلقائي](https://learn.microsoft.com/en-us/power-bi/create-reports/desktop-automatic-page-refresh) تحديث الصفحة النشطة. يمكنك إغلاق التطبيق لتوفير الذاكرة بين مرات العرض.

إذا ظهرت رسالة **Cannot load model** في أول اتصال، أغلق رسالة الخطأ وافتح **Home → Refresh** في الشريط العلوي لإظهار تفاصيل الاتصال. في رسالة **Encryption Support** يعرض Power BI متابعة الاتصال دون تشفير. يخص هذا المشروع نسخة LocalDB الموجودة على الجهاز نفسه. اختر Cancel إن كان التشفير مطلوبًا، وراجع [تعليمات اتصال SQL Server من Microsoft](https://learn.microsoft.com/en-us/power-query/connectors/sql-server). راجع اسم الخادم قبل اتخاذ أي قرار. لا ينفّذ المشروع تغييرات تلقائية على إعدادات أمان الجهاز.

#### نسخة CSV الاختيارية

افتح [Stocks.pbip](powerbi/Stocks.pbip) في Power BI Desktop يدعم مشاريع PBIP وPBIR. استخدم **Refresh** لقراءة ملفي CSV. النموذج في وضع Import ويحتوي على جدولين وعلاقة حسب الرمز ومقاييس DAX. الصفحة الأولى لمقارنة الأسعار والتغيرات، والثانية للقطات اليومية. يحتوي [نموذج البيانات](powerbi/Stocks.SemanticModel/model.bim) على معامل `StockFolder` الخاص بمجلد CSV. إذا غيّرت المسار استخدم سكربت إعادة الربط قبل فتح المشروع. لا يحتاج العرض عبر HTML إلى Power BI.

لا تحتوي الحزمة على ملف PBIX مخزّن مؤقتًا أو بيانات اعتماد. تحتفظ نسخة CSV بمعامل StockFolder، ويعتمد التقرير المتجدد على اسم نسخة LocalDB بدل مسار ملفات CSV.

## الاستعادة والاختبارات

- إذا توقف التخزين عند رسالة فاشلة، افحص الملف والموضع قبل إعادة المحاولة. لا تتخطَّ الرسالة يدويًا لمجرد خفض التأخر.
- إذا كان المنفذ مشغولًا افحص `docker compose ps`. لا توقف خدمات أخرى. راجع `docker compose logs --tail 30 kafka minio` لتحديد الخدمة المتعثرة.
- إذا تعذر فتح قاعدة البيانات بسبب قفل، أغلق اتصال DuckDB الآخر وأعد تشغيل دفعة واحدة فقط.
- اختبارات Python المحلية متاحة عبر `.\.venv\Scripts\python.exe -m unittest -v`. ويفحص `verify.py` المواضع والسجلات والتصدير ونتائج dbt بعد الدفعة المحلية.

المرجع المعماري [real-time-stocks-mds](https://github.com/Jay61616/real-time-stocks-mds). في هذه النسخة نستخدم KRaft وخدمات عند الطلب لتناسب جهاز التدريب.
