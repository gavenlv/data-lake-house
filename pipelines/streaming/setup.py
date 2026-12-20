"""Dataflow 打包入口：把同目录的 transforms.py 一并上传到 worker。"""
import setuptools

setuptools.setup(
    name="lakehouse-streaming",
    version="0.1.0",
    py_modules=["transforms"],
)
