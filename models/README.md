# Models Directory

This directory stores YOLOv8 models for vehicle detection.

## Download Models

Run the download script:

```bash
python scripts/download_model.py --model yolov8n.pt
```

## Available Models

| Model | Size | Speed | mAP | Params |
|-------|------|-------|-----|--------|
| YOLOv8n | 6.2 MB | Fastest | 37.3 | 3.2M |
| YOLOv8s | 22.5 MB | Fast | 44.9 | 11.2M |
| YOLOv8m | 49.7 MB | Medium | 50.2 | 25.9M |
| YOLOv8l | 83.7 MB | Slow | 52.9 | 43.7M |
| YOLOv8x | 131.0 MB | Slowest | 53.9 | 68.2M |

## Recommended Model

For production with GPU: **YOLOv8s** or **YOLOv8m**

For CPU or testing: **YOLOv8n**

## Custom Training

If you need to fine-tune for specific vehicle types or conditions:

```python
from ultralytics import YOLO

# Load pretrained model
model = YOLO('yolov8n.pt')

# Train on custom dataset
model.train(
    data='traffic_dataset.yaml',
    epochs=100,
    imgsz=640,
    batch=16,
    device=0  # GPU
)

# Save trained model
model.save('models/yolov8n_traffic.pt')
```

## Model Files

Place downloaded models here:
- `yolov8n.pt` - Nano model (recommended for testing)
- `yolov8s.pt` - Small model (recommended for production)
- `yolov8m.pt` - Medium model (for high accuracy)
