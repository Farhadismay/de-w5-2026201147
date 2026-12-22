# Qərar jurnalı

## 1. Shuffle partition sayı: 8
Rədd edilən: 200 (default). Səbəb: 8 ilə 1.19 san, 200 ilə 1.84 san; nəticə kiçikdir.

## 2. Join strategiyası: broadcast
Rədd edilən: SortMergeJoin. Səbəb: zona cədvəli cəmi 147 sətirdir; 2.21 san qarşı 10.76 san.

## 3. Data lake partition açarı: gun
Rədd edilən: district. Səbəb: sorğu günə görə filtrləyir; district-də yalnız 12 dəyər var və rayon_8 (zona 25) qat-qat böyükdür.
