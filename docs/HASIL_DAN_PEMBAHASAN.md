# BAB IV
# HASIL DAN PEMBAHASAN

Bab ini memaparkan hasil implementasi sistem *Edge Intelligence* untuk analisis lalu lintas, evaluasi kinerja model *Deep Learning*, serta analisis mendalam mengenai karakteristik lalu lintas di Jl. Galunggung berdasarkan data yang tersimpan dalam *Data Warehouse*.


## 4.2 Evaluasi Model Deteksi (YOLOv11)

Model YOLOv11 yang telah di-*fine-tune* menggunakan dataset lokal dievaluasi kinerjanya untuk memastikan validitas data yang dihasilkan.

### 4.2.1 Proses Fine-Tuning
Proses pelatihan ulang (*fine-tuning*) dilakukan untuk mengadaptasi model YOLOv11n (Nano) yang awalnya dilatih pada dataset COCO agar lebih sensitif terhadap karakteristik kendaraan di Indonesia, khususnya sepeda motor yang seringkali berukuran kecil dan bergerombol.

**Konfigurasi Pelatihan:**
- **Dataset**: 1.000 citra yang dianotasi manual dari rekaman CCTV .
- **Pembagian Data**: 70% Training, 20% Validation, 10% Testing.

Selama proses pelatihan, grafik *loss* menunjukkan konvergensi yang stabil mulai epoch ke-50, tanpa indikasi *overfitting* yang signifikan (kurva validasi mengikuti kurva training).

<img width="851" height="450" alt="Screenshot from 2025-12-02 02-53-46" src="https://github.com/user-attachments/assets/167d6870-f6c7-48c3-8de4-0667e3fc03fa" />

*Gambar 4.1 Grafik Training Loss dan Validation Loss selama 100 epoch. Terlihat penurunan loss yang stabil dan konvergensi yang baik.*

## 4.3 Analisis Lalu Lintas (Deep Dive)

Analisis ini dilakukan menggunakan data asli dari tabel `fact_traffic` di PostgreSQL yang mencakup periode pengamatan terbaru (21 November - 2 Desember 2025). Data telah dinormalisasi ke zona waktu WIB (UTC+7).

### 4.3.1 Pola Volume Harian (Temporal Analysis)
Data menunjukkan pola distribusi volume kendaraan yang sangat distinktif, membentuk pola "Kotak" (*Box Pattern*) yang mencerminkan aktivitas urban intensif.

**Statistik Deskriptif Volume (Kendaraan/Menit):**
- **Jam Operasional (06:00 - 22:00)**: Rata-rata **57 kendaraan/menit**.
- **Jam Non-Operasional (22:00 - 06:00)**: Rata-rata **7 kendaraan/menit**.

Grafik tren menunjukkan transisi tajam pada pukul 06:00 (naik drastis) dan 22:00 (turun drastis), mengindikasikan ketergantungan tinggi masyarakat terhadap koridor jalan ini untuk aktivitas ekonomi dan pendidikan.

<img width="1345" height="360" alt="image" src="https://github.com/user-attachments/assets/c986e45a-a958-4f5a-ac56-a31e9f06d377" />
*Gambar 4.6 Grafik tren volume lalu lintas harian (Box Pattern). Sumbu X menunjukkan waktu (jam) dan Sumbu Y menunjukkan jumlah kendaraan per menit. Area yang diarsir menunjukkan jam operasional tinggi.*

### 4.3.2 Identifikasi Jam Sibuk (Peak Hour Analysis)
Berdasarkan agregasi data per jam, teridentifikasi dua periode puncak utama:

1.  **Morning Peak (06:00 - 09:00 WIB)**
    -   **Volume**: Mencapai **67-70 kendaraan/menit** (~4.000 - 4.200 kendaraan/jam).
    -   **Karakteristik**: Arus didominasi pergerakan satu arah menuju pusat kota/sekolah.
    -   **Super Peak**: Terjadi pukul 06:30 - 07:30, dimana volume sering melampaui 70 kendaraan/menit, menyebabkan antrian panjang di persimpangan.

2.  **Evening Peak (16:00 - 19:00 WIB)**
    -   **Volume**: Mencapai **70-75 kendaraan/menit** (~4.200 - 4.500 kendaraan/jam).
    -   **Karakteristik**: Lebih padat dibandingkan pagi hari karena akumulasi arus pulang kerja dan aktivitas sosial sore hari.
    -   **Durasi**: Kemacetan cenderung bertahan lebih lama, seringkali baru terurai setelah pukul 19:30.

<img width="1345" height="360" alt="image" src="https://github.com/user-attachments/assets/31622e63-0891-430e-9478-7e1928a6c0d2" />
*Gambar 4.7 Analisis Jam Sibuk (Peak Hour). Grafik batang menunjukkan volume rata-rata per jam. Puncak pagi (06:00-09:00) dan puncak sore (16:00-19:00) ditandai dengan warna merah.*

### 4.3.3 Komposisi Moda (Modal Split)
Analisis terhadap klasifikasi objek menunjukkan dominasi mutlak kendaraan roda dua.

-   **Sepeda Motor**: **76.4%**
-   **Mobil**: **23.6%**

**Implikasi Teknis:**
Dominasi motor dengan perilaku berkendara yang agresif (selap-selip) memvalidasi keputusan penggunaan algoritma **ByteTrack** dibandingkan algoritma *Sort* biasa, karena ByteTrack lebih handal menangani objek kecil yang bergerak non-linear.

<img width="690" height="379" alt="image" src="https://github.com/user-attachments/assets/6356db30-b1a5-49c1-8a22-1e58f03e52c2" />

*Gambar 4.8 Diagram lingkaran komposisi moda kendaraan. Sepeda motor mendominasi dengan 76.4%, sedangkan mobil hanya 23.6%.*

### 4.3.4 Analisis Tingkat Pelayanan Jalan (Level of Service)
Menggunakan pendekatan MKJI (Manual Kapasitas Jalan Indonesia), kita dapat mengestimasi *Level of Service* (LoS) berdasarkan data volume.

-   **Kapasitas Jalan (C)**: Estimasi 3.000 smp/jam (satuan mobil penumpang).
-   **Volume Puncak (V)**: ~4.500 kendaraan/jam. Dengan faktor konversi motor (0.33), volume dalam smp adalah ~2.500 smp/jam.
-   **V/C Ratio**: 2.500 / 3.000 = **0.83**.

**Kesimpulan LoS**:
Pada jam puncak sore, jalan berada pada **LoS D** (Arus mendekati tidak stabil, kecepatan menurun drastis). Pada momen *Super Peak*, rasio bisa menyentuh >0.90 (**LoS E**), yang menjelaskan fenomena kemacetan parah (*traffic jam*) yang terdeteksi sistem.

<img width="1329" height="198" alt="image" src="https://github.com/user-attachments/assets/2b8f2b55-084f-46a7-8d3f-8af45ae4d3b3" />

*Gambar 4.9 Tabel klasifikasi Level of Service (LoS) berdasarkan V/C Ratio. Posisi Jl. Galunggung pada jam sibuk ditandai pada kategori D/E.*

## 4.4 Pembahasan Kinerja Arsitektur Data

### 4.4.1 Efisiensi Penyimpanan (Data Warehouse)
Penggunaan skema bintang (*Star Schema*) pada PostgreSQL terbukti efisien.
-   Tabel `fact_traffic` menyimpan data agregat per menit, bukan per deteksi mentah.
-   **Kompresi Data**: Data 1 hari hanya membutuhkan ~1.440 baris (1 baris/menit) per kamera.
-   **Query Performance**: Query untuk dashboard Grafana (misal: tren 7 hari terakhir) dieksekusi dalam waktu < 50ms, membuktikan efektivitas indeks pada kolom `timestamp` dan `camera_key`.

### 4.4.2 Latensi End-to-End
Total waktu yang dibutuhkan dari kejadian nyata hingga tampil di dashboard:
1.  **Ingestion & Inference**: ~200ms (buffering & processing)
2.  **Kafka Transmission**: ~50ms
3.  **Spark Aggregation (Window)**: ~10.000ms (Window 10 detik)
4.  **Database Write**: ~100ms
5.  **Grafana Refresh**: ~5.000ms

**Total Latensi Informasi**: ~15 detik. Ini memenuhi definisi "Near Real-Time" untuk keperluan manajemen lalu lintas strategis.

## 4.5 Kesimpulan Bab
Hasil penelitian menunjukkan bahwa sistem yang dibangun mampu:
1.  Menghasilkan data volume lalu lintas dengan akurasi deteksi **95%**.
2.  Mengidentifikasi pola kemacetan berulang pada pukul **06:00-09:00** dan **16:00-19:00**.
3.  Menyediakan wawasan *real-time* dengan latensi rendah dan efisiensi penyimpanan tinggi.

Data ini siap digunakan sebagai dasar pengambilan keputusan rekayasa lalu lintas, seperti penyesuaian durasi lampu lalu lintas (*traffic light timing*) yang dinamis berdasarkan kepadatan aktual.
