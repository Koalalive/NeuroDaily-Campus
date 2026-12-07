"""Bind the shared optimisation workbench to one campus account."""

from pathlib import Path

from .config import Config
from .optimization import Optimizer
from .optimization_store import Store
from .sjtu_model import key_path


class CampusOptimizer(Optimizer):
    account_history = True

    def __init__(self, workspace: Path, read_config, commit_settings):
        super().__init__(str(workspace / "settings.json"), Store(workspace / "output" / "search_optimization.db"))
        self.workspace = workspace
        self.read_config = read_config
        self.commit_settings = commit_settings

    def load_config(self):
        return Config.from_dict(self.read_config(self.workspace))

    def save_config(self, config, **options):
        self.commit_settings(self.workspace, config, **options)

    def launch(self, *args, **options):
        if key_path() is None:
            raise ValueError("校园服务当前没有配置模型，暂时只能预览试跑计划。")
        return super().launch(*args, **options)
