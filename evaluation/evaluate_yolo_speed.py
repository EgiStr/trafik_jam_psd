#!/usr/bin/env python3
"""
YOLO Speed Performance Evaluation for Production Readiness
Evaluates inference speed, memory usage, and throughput for real-time traffic analysis.
"""

import os
import sys
import time
import torch
import numpy as np
import psutil
import GPUtil
from ultralytics import YOLO
import cv2
import onnxruntime as ort
from typing import Dict, List, Tuple
import json
from datetime import datetime
import argparse
import warnings
warnings.filterwarnings('ignore')

class YOLOSpeedEvaluator:
    def __init__(self, model_path: str, model_type: str = "pytorch"):
        """
        Initialize YOLO speed evaluator

        Args:
            model_path: Path to model file (.pt or .onnx)
            model_type: "pytorch" or "onnx"
        """
        self.model_path = model_path
        self.model_type = model_type
        self.model = None
        self.session = None
        self.input_shape = (640, 640)  # Standard YOLO input size

        # Hardware detection
        self.has_cuda = torch.cuda.is_available()
        self.gpu_name = "N/A"
        if self.has_cuda:
            self.gpu_name = torch.cuda.get_device_name(0)

        # Performance metrics storage
        self.metrics = {
            'inference_times': [],
            'memory_usage': [],
            'gpu_memory': [],
            'cpu_usage': []
        }

        self._load_model()

    def _load_model(self):
        """Load the YOLO model based on type"""
        try:
            if self.model_type == "pytorch":
                self.model = YOLO(self.model_path)
                if self.has_cuda:
                    self.model.to('cuda')
                    print(f"✓ Loaded PyTorch model on CUDA: {self.gpu_name}")
                else:
                    print("✓ Loaded PyTorch model on CPU")
            elif self.model_type == "onnx":
                self.session = ort.InferenceSession(self.model_path)
                # Set execution provider priority
                if self.has_cuda:
                    self.session.set_providers(['CUDAExecutionProvider', 'CPUExecutionProvider'])
                    print(f"✓ Loaded ONNX model on CUDA: {self.gpu_name}")
                else:
                    self.session.set_providers(['CPUExecutionProvider'])
                    print("✓ Loaded ONNX model on CPU")
            else:
                raise ValueError(f"Unsupported model type: {self.model_type}")

        except Exception as e:
            print(f"✗ Failed to load model: {e}")
            sys.exit(1)

    def create_test_frames(self, num_frames: int = 100) -> List[np.ndarray]:
        """Create synthetic test frames simulating traffic camera input"""
        frames = []

        # Create base frame with some traffic-like content
        base_frame = np.random.randint(0, 255, (1080, 1920, 3), dtype=np.uint8)

        # Add some rectangles to simulate vehicles
        for _ in range(10):
            x1, y1 = np.random.randint(0, 1600), np.random.randint(0, 800)
            x2, y2 = x1 + np.random.randint(50, 200), y1 + np.random.randint(30, 100)
            cv2.rectangle(base_frame, (x1, y1), (x2, y2), (255, 255, 255), -1)

        for i in range(num_frames):
            # Add slight variations to simulate different frames
            noise = np.random.normal(0, 5, base_frame.shape).astype(np.uint8)
            frame = cv2.add(base_frame, noise)
            frames.append(frame)

        return frames

    def _get_memory_usage(self) -> Dict:
        """Get current memory usage statistics"""
        memory = psutil.virtual_memory()
        process = psutil.Process()

        gpu_memory = 0
        if self.has_cuda:
            try:
                gpu_info = GPUtil.getGPUs()[0]
                gpu_memory = gpu_info.memoryUsed
            except:
                gpu_memory = 0

        return {
            'ram_used_mb': memory.used / 1024 / 1024,
            'ram_percent': memory.percent,
            'process_ram_mb': process.memory_info().rss / 1024 / 1024,
            'gpu_memory_mb': gpu_memory,
            'cpu_percent': psutil.cpu_percent(interval=None)
        }

    def benchmark_inference(self, frames: List[np.ndarray], warmup_frames: int = 10) -> Dict:
        """
        Benchmark inference speed and resource usage

        Args:
            frames: List of test frames
            warmup_frames: Number of warmup frames to ignore

        Returns:
            Dictionary with performance metrics
        """
        print(f"\n🔬 Running inference benchmark on {len(frames)} frames...")
        print(f"   Warmup frames: {warmup_frames}")
        print(f"   Model: {self.model_path}")
        print(f"   Type: {self.model_type.upper()}")

        inference_times = []
        memory_snapshots = []

        # Warmup phase
        print("   Warming up model...")
        for i in range(min(warmup_frames, len(frames))):
            self._run_inference(frames[i])

        # Benchmark phase
        print("   Running benchmark...")
        start_time = time.time()

        for i, frame in enumerate(frames[warmup_frames:], 1):
            if i % 20 == 0:
                print(f"   Processed {i}/{len(frames) - warmup_frames} frames...")

            # Record memory before inference
            mem_before = self._get_memory_usage()

            # Run inference and measure time
            inference_start = time.time()
            result = self._run_inference(frame)
            inference_time = time.time() - inference_start

            # Record memory after inference
            mem_after = self._get_memory_usage()

            inference_times.append(inference_time)
            memory_snapshots.append({
                'before': mem_before,
                'after': mem_after,
                'inference_time': inference_time
            })

        total_time = time.time() - start_time

        # Calculate statistics
        stats = self._calculate_statistics(inference_times, memory_snapshots)

        print("\n✅ Benchmark completed!")
        print(f"   Average inference: {stats['timing']['avg_inference_ms']:.3f} ms")
        print(f"   FPS: {stats['timing']['fps']:.3f}")
        print(f"   Peak RAM usage: {stats['memory']['max_ram_mb']:.1f} MB")
        print(f"   Peak GPU usage: {stats['memory']['max_gpu_mb']:.1f} MB")
        return stats

    def _run_inference(self, frame: np.ndarray):
        """Run inference on a single frame"""
        if self.model_type == "pytorch":
            # YOLO PyTorch inference
            results = self.model(frame, verbose=False)
            return results
        elif self.model_type == "onnx":
            # ONNX inference
            # Preprocess frame
            input_tensor = self._preprocess_frame(frame)

            # Run inference
            outputs = self.session.run(None, {self.session.get_inputs()[0].name: input_tensor})
            return outputs

    def _preprocess_frame(self, frame: np.ndarray) -> np.ndarray:
        """Preprocess frame for ONNX model"""
        # Resize to model input size
        resized = cv2.resize(frame, self.input_shape)

        # Convert to float32 and normalize
        input_tensor = resized.astype(np.float32) / 255.0

        # Transpose to NCHW format
        input_tensor = np.transpose(input_tensor, (2, 0, 1))

        # Add batch dimension
        input_tensor = np.expand_dims(input_tensor, axis=0)

        return input_tensor

    def _calculate_statistics(self, inference_times: List[float], memory_snapshots: List[Dict]) -> Dict:
        """Calculate comprehensive performance statistics"""
        if not inference_times:
            return {}

        # Basic timing statistics
        avg_inference = np.mean(inference_times)
        median_inference = np.median(inference_times)
        p95_inference = np.percentile(inference_times, 95)
        p99_inference = np.percentile(inference_times, 99)
        min_inference = np.min(inference_times)
        max_inference = np.max(inference_times)

        # Throughput calculations
        fps = 1.0 / avg_inference
        throughput_30fps = 30 / fps  # How many instances needed for 30 FPS
        throughput_60fps = 60 / fps  # How many instances needed for 60 FPS

        # Memory statistics
        ram_usage = [snap['after']['ram_used_mb'] for snap in memory_snapshots]
        gpu_usage = [snap['after']['gpu_memory_mb'] for snap in memory_snapshots]

        avg_ram = np.mean(ram_usage) if ram_usage else 0
        max_ram = np.max(ram_usage) if ram_usage else 0
        avg_gpu = np.mean(gpu_usage) if gpu_usage else 0
        max_gpu = np.max(gpu_usage) if gpu_usage else 0

        return {
            'timing': {
                'avg_inference_ms': avg_inference * 1000,
                'median_inference_ms': median_inference * 1000,
                'p95_inference_ms': p95_inference * 1000,
                'p99_inference_ms': p99_inference * 1000,
                'min_inference_ms': min_inference * 1000,
                'max_inference_ms': max_inference * 1000,
                'fps': fps,
                'throughput_30fps': throughput_30fps,
                'throughput_60fps': throughput_60fps
            },
            'memory': {
                'avg_ram_mb': avg_ram,
                'max_ram_mb': max_ram,
                'avg_gpu_mb': avg_gpu,
                'max_gpu_mb': max_gpu
            },
            'hardware': {
                'has_cuda': self.has_cuda,
                'gpu_name': self.gpu_name,
                'cpu_count': psutil.cpu_count(),
                'total_ram_gb': psutil.virtual_memory().total / 1024 / 1024 / 1024
            },
            'model': {
                'path': self.model_path,
                'type': self.model_type
            }
        }

    def evaluate_production_readiness(self, stats: Dict) -> Dict:
        """
        Evaluate if the model is production-ready based on performance metrics

        Production requirements for real-time traffic analysis:
        - Inference < 33ms (30 FPS)
        - Inference < 16ms (60 FPS)
        - Memory usage reasonable for deployment
        """
        print("\n🏭 PRODUCTION READINESS EVALUATION")

        readiness_score = 0
        max_score = 5
        issues = []
        recommendations = []

        # Speed requirements
        avg_inference = stats['timing']['avg_inference_ms']

        if avg_inference < 16:  # 60 FPS
            readiness_score += 2
            print("✅ EXCELLENT: Supports 60+ FPS real-time processing")
        elif avg_inference < 33:  # 30 FPS
            readiness_score += 1.5
            print("✅ GOOD: Supports 30 FPS real-time processing")
        elif avg_inference < 100:  # 10 FPS
            readiness_score += 1
            print("⚠️  ACCEPTABLE: Supports 10 FPS processing (may need optimization)")
        else:
            readiness_score += 0.5
            issues.append("Slow inference speed")
            print("❌ SLOW: May not suitable for real-time processing")
            recommendations.append("Consider model optimization or hardware upgrade")

        # Memory requirements
        max_ram = stats['memory']['max_ram_mb']
        max_gpu = stats['memory']['max_gpu_mb']

        if max_ram < 4096:  # 4GB RAM
            readiness_score += 1
            print("✅ GOOD: Reasonable RAM usage")
        else:
            issues.append("High RAM usage")
            print("⚠️  HIGH RAM: May require more memory")
            recommendations.append("Consider memory optimization or larger instances")

        if self.has_cuda and max_gpu < 4096:  # 4GB GPU RAM
            readiness_score += 1
            print("✅ GOOD: Reasonable GPU memory usage")
        elif self.has_cuda:
            issues.append("High GPU memory usage")
            print("⚠️  HIGH GPU: May require GPU with more memory")
            recommendations.append("Consider GPU with larger memory or model quantization")

        # Hardware optimization
        if self.has_cuda:
            readiness_score += 0.5
            print("✅ BONUS: GPU acceleration available")
        else:
            print("⚠️  CPU ONLY: Consider GPU for better performance")
            recommendations.append("Deploy on GPU instances for better performance")

        # Model type optimization
        if self.model_type == "onnx":
            readiness_score += 0.5
            print("✅ BONUS: Using optimized ONNX format")
        else:
            recommendations.append("Consider converting to ONNX for production deployment")

        # Calculate final score and readiness
        readiness_percent = (readiness_score / max_score) * 100

        if readiness_percent >= 80:
            overall_readiness = "PRODUCTION READY"
            color = "🟢"
        elif readiness_percent >= 60:
            overall_readiness = "READY WITH OPTIMIZATIONS"
            color = "🟡"
        else:
            overall_readiness = "NEEDS OPTIMIZATION"
            color = "🔴"

        print(f"\n{color} OVERALL READINESS: {overall_readiness} ({readiness_percent:.1f}%)")

        if issues:
            print("\n❌ ISSUES FOUND:")
            for issue in issues:
                print(f"   • {issue}")

        if recommendations:
            print("\n💡 RECOMMENDATIONS:"   )
            for rec in recommendations:
                print(f"   • {rec}")

        return {
            'readiness_score': readiness_score,
            'max_score': max_score,
            'readiness_percent': readiness_percent,
            'overall_readiness': overall_readiness,
            'issues': issues,
            'recommendations': recommendations
        }

    def run_full_evaluation(self, num_frames: int = 200) -> Dict:
        """Run complete evaluation suite"""
        print("🚀 STARTING YOLO PRODUCTION READINESS EVALUATION")
        print("=" * 60)

        # Create test frames
        frames = self.create_test_frames(num_frames)

        # Run benchmark
        stats = self.benchmark_inference(frames)

        # Evaluate production readiness
        readiness = self.evaluate_production_readiness(stats)

        # Combine results
        results = {
            'timestamp': datetime.now().isoformat(),
            'evaluation_type': 'yolo_speed_performance',
            'statistics': stats,
            'production_readiness': readiness
        }

        return results

    def save_results(self, results: Dict, output_file: str = None):
        """Save evaluation results to JSON file"""
        if output_file is None:
            timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
            output_file = f"yolo_speed_evaluation_{timestamp}.json"

        with open(output_file, 'w') as f:
            json.dump(results, f, indent=2, default=str)

        print(f"\n💾 Results saved to: {output_file}")


def main():
    parser = argparse.ArgumentParser(description='YOLO Speed Performance Evaluation')
    parser.add_argument('--model', required=True, help='Path to YOLO model (.pt or .onnx)')
    parser.add_argument('--type', choices=['pytorch', 'onnx'], default='pytorch',
                       help='Model type (default: pytorch)')
    parser.add_argument('--frames', type=int, default=200,
                       help='Number of test frames (default: 200)')
    parser.add_argument('--output', help='Output JSON file path')

    args = parser.parse_args()

    # Check if model file exists
    if not os.path.exists(args.model):
        print(f"❌ Model file not found: {args.model}")
        sys.exit(1)

    # Run evaluation
    evaluator = YOLOSpeedEvaluator(args.model, args.type)
    results = evaluator.run_full_evaluation(args.frames)
    evaluator.save_results(results, args.output)

    print("\n🎉 Evaluation completed successfully!")


if __name__ == "__main__":
    main()