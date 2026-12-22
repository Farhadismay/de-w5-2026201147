# Həftə 5: PySpark, skew və data lake

**ID:** 2026201147 · **Sessiya:** w5_2026201147 · **Spark:** 3.5.5, local[*], driver 2 GB
**Kompüter (WSL):** 6 nüvə, 3.5 GiB RAM, 1 GiB swap
Vaxtlar 3 icranın medianıdır (cache yaratma bir dəfə ölçülüb).

## 1. Hazırlıq
3 Parquet faylı, 147 zona, **5 585 454** sətir, **6** partition.
Sxem: trip_id long, pickup_ts timestamp_ntz, pickup_zone long, distance_km double, fare double, payment string.

## 2. Təmizləmə
| Problem | Say | Qayda |
|---|---|---|
| fare < 0 | 11 153 | silindi |
| distance_km <= 0 | 9 | silindi |
| payment = "CARD " | 1 395 706 | trim + lower ilə "card" |
| null / dublikat trip_id | 0 / 0 | dəyişiklik yoxdur |

Təmiz data: **5 574 292** sətir. fare və distance_km decimal tipinə çevrildi. Python UDF istifadə edilməyib.

## 3. Join və aqreqasiya
Rayon × gün üzrə gediş sayı, gəlir və orta məsafə hesablandı. SQL variantı ilə fərq: 0 sətir.

| Join | Plandakı tip | Vaxt |
|---|---|---|
| broadcast | BroadcastHashJoin | 2.21 san |
| broadcast-sız | SortMergeJoin | 10.76 san |

Broadcast təxminən 4.9 dəfə sürətlidir: kiçik zona cədvəli paylanır, böyük cədvəl join üçün shuffle və sort olunmur.

## 4. Skew
**Zona 25: 2 361 864 gediş, 42.37%.**

Skew mərhələsi (64 task, AQE söndürülüb, screenshots/skew.png):

| | Median | Max |
|---|---|---|
| Müddət | 27 ms | 0.7 s |
| Sətir | 44 057 | 2 383 633 |

| Variant | Vaxt |
|---|---|
| birmərhələli | 1.90 san |
| salting (16 salt) | 2.61 san |

Nəticələr eynidir (iki istiqamətdə exceptAll = 0). Salting bu datada yavaş oldu: əlavə aqreqasiya və shuffle yaranır, ən ağır task isə cəmi 0.7 s idi, yəni qazanılacaq vaxt az idi.
Qeyd: skew-u göstərmək üçün repartition(64, "pickup_zone") istifadə olunub. Adi groupBy-da yerli (partial) aqreqasiya skew-un təsirini xeyli azaldır.

## 5. Performans (AQE söndürülüb)
| Ölçmə | Vaxt |
|---|---|
| shuffle.partitions = 200 | 1.84 san |
| shuffle.partitions = 8 | 1.19 san |
| iki aqreqasiya, cache-siz | 0.53 san |
| cache yaratma (count) | 5.74 san |
| iki aqreqasiya, cache ilə | 0.88 san |

8 partition sürətlidir, çünki nəticə kiçikdir və 200 kiçik task əlavə idarəetmə xərci yaradır.
Cache fayda vermədi: Parquet-dən yalnız lazımi sütunlar onsuz da tez oxunur. Ehtimal olunan əlavə səbəb az RAM-dır.

## 6. Data lake
Nəticə gün üzrə partitionlandı: **84 qovluq, 84 fayl** (3 ay × 28 gün).
`gun = '2026-02-10'` filtrində planda `PartitionFilters: [isnotnull(gun), (gun = 2026-02-10)]` görünür, yəni partition pruning işləyir.

### Spark lazım idimi?
| Eyni aqreqasiya | Vaxt |
|---|---|
| Spark (broadcast) | 2.21 san |
| DuckDB | 0.29 san |

Xeyr. Təxminən 5.6 milyon sətir bir kompüterə sığır və DuckDB təxminən 7.6 dəfə sürətli oldu. Spark data bir maşının imkanlarını aşanda özünü doğruldar.

## Sınanan məsləhətlər
- explain("formatted"): join tipini və PartitionFilters-i tapmaq asanlaşdı.
- setJobDescription: Spark UI-da job-ların hansı addıma aid olduğu göründü.
- DuckDB müqayisəsi: bu həcm üçün Spark-ın əlavə xərci böyükdür.

## Maraqlı sual
16 nüvədə bir task 30 s, qalan 15-i 1 s çəkirsə, mərhələ təxminən 30 s çəkir, çünki ən yavaş task gözlənilir.
