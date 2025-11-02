#!/usr/bin/env python3
"""
Download YOLOv11 Model
Downloads pre-trained YOLOv11 model for vehicle detection.
"""

import os
from pathlib import Path
from ultralytics import YOLO

def download_model(model_name: str = "yolo11n.pt", models_dir: str = "models"):
    """
    Download YOLOv11 model.
    
    Args:
        model_name: Model variant (yolo11n, yolo11s, yolo11m, yolo11l, yolo11x)
        models_dir: Directory to save the model
    """
    # Create models directory
    models_path = Path(models_dir)
    models_path.mkdir(parents=True, exist_ok=True)
    
    model_path = models_path / model_name
    
    print(f"Downloading YOLOv11 model: {model_name}")
    print(f"Saving to: {model_path}")
    
    # Download model (this will automatically download if not present)
    model = YOLO(model_name)
    
    # Save to models directory
    if not model_path.exists():
        import shutil
        source = Path.home() / ".ultralytics" / "models" / model_name
        if source.exists():
            shutil.copy(source, model_path)
            print(f"✓ Model saved to {model_path}")
    
    # Verify model
    print("\nModel information:")
    print(f"- Classes: {len(model.names)}")
    print(f"- Model type: {model.type}")
    print(f"- Task: {model.task}")
    
    print("\nVehicle classes available:")
    vehicle_classes = {2: 'car', 3: 'motorcycle', 5: 'bus', 7: 'truck'}
    for class_id, class_name in vehicle_classes.items():
        print(f"  {class_id}: {class_name}")
    
    print("\n✓ Model download completed!")
    print(f"\nYou can now use this model in your Spark job:")
    print(f"  --model-path {model_path}")

if __name__ == "__main__":
    import argparse
    
    parser = argparse.ArgumentParser(description="Download YOLOv11 model")
    parser.add_argument(
        "--model",
        default="yolo11n.pt",
        choices=["yolo11n.pt", "yolo11s.pt", "yolo11m.pt", "yolo11l.pt", "yolo11x.pt"],
        help="YOLOv11 model variant (n=nano, s=small, m=medium, l=large, x=extra-large)"
    )
    parser.add_argument(
        "--models-dir",
        default="models",
        help="Directory to save models"
    )
    
    args = parser.parse_args()
    
    download_model(args.model, args.models_dir)
