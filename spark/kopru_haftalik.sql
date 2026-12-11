-- Oturum 6 | Ödev: bir hafta önceyle karşılaştırma
-- Bu dosyayı siz doldurursunuz. Çalıştırma, terminalde depo kökünden:
--   bash oturumlar/06/spark.sh -f spark/kopru_haftalik.sql
-- Dosya kendi başına çalışır: ikinci kez çalıştığında aynı tabloyu verir.

-- Adım 1. lake.gold.kopru_haftalik tablosu
-- Kaynak: lake.gold.kopru_saatlik. Her köprü, gün ve saat için bir satır.
-- 7 gün önceki satırı olmayan satırlar tabloya girmez.
CREATE OR REPLACE TABLE lake.gold.kopru_haftalik
USING iceberg
AS
SELECT b.kopru, b.tarih, b.saat, b.ort_arac,
       g.ort_arac AS gecen_hafta,
       round(b.ort_arac - g.ort_arac, 1) AS fark
FROM lake.gold.kopru_saatlik b
JOIN lake.gold.kopru_saatlik g
  ON b.kopru = g.kopru AND b.saat = g.saat AND g.tarih = date_sub(b.tarih, 7);

-- Adım 2. Bakım ekibinin sorusu: gece 03.00 te trafiği haftadan haftaya en çok oynayan köprü
-- Her köprü için saat 3 satırlarında fark in mutlak değerinin ortalaması, büyükten küçüğe.
SELECT kopru, round(avg(abs(fark)), 1) AS ort_oynama
FROM lake.gold.kopru_haftalik
WHERE saat = 3
GROUP BY kopru
ORDER BY ort_oynama DESC;

-- Performans notu. Her sorunun altındaki Cevap satırlarını doldurun.
-- 1. Spark Adım 1 deki join için hangi stratejiyi seçti? Planın hangi satırında göründü, neden bu stratejiyi seçti?
-- Cevap: Spark BroadcastHashJoin seçti. EXPLAIN planında "BroadcastHashJoin [kopru, saat, date_sub(tarih, 7)] ... Inner, BuildRight" satırı ve altında BroadcastExchange var.
-- Çünkü g tarafı olan lake.gold.kopru_saatlik çok küçük: .files tablosuna göre tek dosya ve yaklaşık 207,5 KB (40.083 satır).
-- Bu boyut Spark'ın yayın eşiğinin (varsayılan 10 MB) çok altında, bu yüzden küçük tablo bütün çalışanlara yayınlanıyor ve iki tarafı da karıştırıp sıralamak (shuffle ve SortMergeJoin) gerekmiyor.
-- 2. lake.gold.kopru_haftalik kaç dosyadan oluşuyor? Bu tabloya partition ekler miydiniz? Neden?
-- Cevap: Tablo tek dosyadan oluşuyor (dosya = 1, ortalama boyut yaklaşık 259,3 KB, toplam 37.226 satır).
-- Hayır, partition eklemezdim. Uygulama 4 de gösterdi ki PARTITIONED BY (tarih) her gün için ayrı klasör ve en az bir ayrı dosya yaratır.
-- Bu tabloda 360 küsur gün var, yani yüzlerce çok küçük dosya olurdu. Veri zaten tek dosyaya sığacak kadar küçük (yaklaşık 260 KB).
-- Küçük dosyalar sorguyu yavaşlatır, metadata yükünü artırır ve her gece yeni snapshot ve dosya birikir. Partition ancak tablo büyüyüp sorgular günlere göre süzülürse işe yarar.
-- 3. Adım 2 nin sonucuna göre bakım ekibi geçen haftanın gece trafiğine hangi köprüde en az güvenebilir?
-- Cevap: Yavuz Sultan Selim Köprüsü. Gece 03.00 te haftadan haftaya ortalama mutlak oynaması 13,1 araçla en yüksek.
-- Sıralamanın devamı: Haliç Köprüsü 7,2, 15 Temmuz Şehitler Köprüsü 6,0, Fatih Sultan Mehmet Köprüsü 5,5 ve Galata Köprüsü 4,5.
-- Yani Yavuz Sultan Selim Köprüsünde geçen haftanın gece trafiği bu haftanın en kötü tahmincisi, Galata Köprüsünde ise en güvenilir.
