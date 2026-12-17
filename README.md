# DataOps Pipeline

Kirli mağaza işlemlerini RustFS'ten okuyup Pandas ile temizler, PostgreSQL `traindb.public.clean_data_transactions` tablosuna full load yazar.

```
dev --PR--> main --GitDagBundle--> Airflow 3 --SSHOperator--> spark_client --> PostgreSQL
                                                                  ^
                                     RustFS dataops-bronze/raw ---+
```

## Nasıl çalışır?

| Parça | Görev |
|---|---|
| `dags/dataops_pipeline.py` | `main_watcher` her dakika main'in commit'ine bakar, değiştiyse `clean_transactions` DAG'ını tetikler |
| `jobs/clean_transactions.py` | Oku, temizle, PostgreSQL'e yaz |
| `spark_client/Dockerfile` | SSH sunucusu + Pandas (uygulama kodu imajda yok) |
| `tools/upload_to_bronze.py` | Veri üretici: CSV'yi bronze bucket'ına yükler |

Kod hiçbir container'a elle kopyalanmaz: Airflow DAG'ları `GitDagBundle` ile main'den okur, `deploy_code_to_spark_client` görevi de aynı commit'i `spark_client` içine çeker.

## Temizlik kuralları

- Şehir adlarındaki fazla karakterler silinir (`New York(` -> `New York`)
- `product_id` sonundaki fazla karakter silinir (`72619323C` -> `72619323`)
- Fiyatlardan `$` kaldırılır, `numeric(10,2)` yapılır; tarih `date` olur
- Eksik `sp`, `discount`, `mrp` değerleri `sp = mrp - discount` ile hesaplanır; hesaplanamayan satır atılır
- Tekrarlar temizlikten sonra silinir

Sonuç: 37.853 ham satır -> 5.941 temiz satır.

## Kurulum

Önkoşul: `rustfs` (9000) ve `postgres` container'ları çalışıyor olmalı. `postgres` farklı bir Docker ağındaysa `.env` içindeki `PG_NETWORK` değerini değiştirin.

```bash
bash setup_env.sh                          # .env üretir, traindb'yi oluşturur
docker compose up -d --build
docker compose run --rm data-generator     # CSV'yi RustFS'e yükler
```

Airflow: http://localhost:8088
