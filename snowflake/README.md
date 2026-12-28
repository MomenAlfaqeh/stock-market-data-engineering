# مسار Snowflake الاختياري

لم نتصل بحساب Snowflake. استخدمنا `dbt parse --target snowflake` للتحقق من قراءة الإعدادات والنماذج فقط. لا يختبر ذلك صلاحيات الحساب أو تنفيذ SQL أو توافقه الكامل. الأوامر أدناه مخصصة لبيئة تجريبية مصرح بها لاحقًا وقد تستهلك أرصدة عند تشغيل المستودع.

1. راجع [setup.sql](setup.sql) مع مسؤول البيئة. استخدم قاعدة ومخططات معزولة للمشروع. اربط المستخدم بدور STOCK_LAB_ROLE بموجب صلاحيات المؤسسة. يحتاج الحساب إلى إعداد مصادقة بمفتاح خاص مدعوم في الموصل وdbt. خزّن ملف المفتاح خارج المشروع. يستخدم المسار الحالي ملف PKCS#8 غير مشفّر محمي بصلاحيات نظام الملفات.
2. ثبّت الإضافات الاختيارية عبر `.\.venv\Scripts\python.exe -m pip install -r orchestration/cloud.txt`. عرّف في جلسة التشغيل `SNOWFLAKE_ACCOUNT` و`SNOWFLAKE_USER` و`SNOWFLAKE_PRIVATE_KEY_PATH` كمسار مطلق. الدور والمستودع الافتراضيان هما STOCK_LAB_ROLE وSTOCK_LAB_WH.
3. بعد تصريح التشغيل فقط، نفّذ `.\.venv\Scripts\python.exe -m pipeline.batch all --target snowflake`. يقرأ البرنامج MinIO المحلي بنفسه ويستخدم الاتصال لتحميل الصفوف. لا يتطلب وصول Snowflake إلى عنوان localhost. يستخدم نموذج dbt المحدد نفس تعريفات SQL. تُحدّث نتائج التصدير ملفات runtime نفسها، لذا احفظ نسخة إن احتجت إلى مقارنة النتائج.
4. بديل التشغيل عبر حاوية Airflow مهيأ في `compose.cloud.yaml`. نفّذه من جذر المشروع بالأمر `docker compose -f compose.yaml -f compose.airflow.yaml -f compose.cloud.yaml run --rm --no-deps --build airflow` عند توفر الصلاحيات فقط. يلزم تشغيل MinIO ووجود بيانات خام. يُركب ملف المفتاح كسر وقت التشغيل. لا يضاف إلى بناء الصورة.
5. افحص أعداد الصفوف بواسطة `select count(*) from STOCK_LAB.RAW.STOCK_QUOTES` وقارن آخر الأسعار مع `select * from STOCK_LAB.ANALYTICS.GOLD_LATEST order by symbol`. يفحص `verify.py` المسار المحلي فقط.
6. للربط المباشر مع Power BI أنشئ دالة Power Query باسم `ReadGold` من [Snowflake.pq](../powerbi/Snowflake.pq). استدعها في استعلامي Latest وDaily بمعرّف خادمك واسم المستودع واسم الجدول GOLD_LATEST أو GOLD_DAILY. لا تضع بيانات الاعتماد في التعبير. اختر تسجيل الدخول داخل Power BI.

للتأكد من إعداد الهدف دون تنفيذ استعلامات: `.\.venv\Scripts\python.exe -m pipeline.batch parse --target snowflake`.
