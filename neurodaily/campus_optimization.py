"""Bind the shared optimisation workbench to one campus account."""

from pathlib import Path

from .config import Config
from .optimization import Optimizer
from .optimization_store import Store
from .sjtu_model import configured


class CampusOptimizer(Optimizer):
    account_history = True

    def __init__(self, workspace: Path, read_config, commit_settings, prepare_config):
        super().__init__(str(workspace / "settings.json"), Store(workspace / "output" / "search_optimization.db"))
        self.workspace = workspace
        self.read_config = read_config
        self.commit_settings = commit_settings
        self.prepare_config = prepare_config

    def load_config(self):
        return Config.from_dict(self.read_config(self.workspace))

    def save_config(self, config, **options):
        self.commit_settings(self.workspace, config, **options)

    def effective_config(self, config, *, origin):
        return self.prepare_config(self.workspace, config, origin=origin)

    def launch(self, *args, **options):
        if not configured():
            raise ValueError("校园服务当前没有配置模型，暂时只能预览试跑计划。")
        return super().launch(*args, **options)
