# -*- coding: utf-8 -*-
"""
LLMMhå‚!W

d!WÐ›LLMMh„å‚{(Ž
- 9nMnúMhž‹
- ¡Mh„}h
- Ð›MhèŒŒÑ°:6
"""

import logging
from typing import Dict, Type, Optional, List
from ..config import ModelConfig, LLMProvider
from ..exceptions import LLMAdapterError
from .base import BaseLLMAdapter

logger = logging.getLogger(__name__)


class LLMAdapterFactory:
    """LLMMhå‚{
    
    #úŒ¡ÍLLMMhž‹/
    - 9nÐ›Fê¨	éMh
    - Mhž‹XŒ(
    - ¨MhèŒ
    """
    
    def __init__(self):
        """ËMhå‚"""
        self._adapters: Dict[LLMProvider, Type[BaseLLMAdapter]] = {}
        self._instances: Dict[str, BaseLLMAdapter] = {}
        self._register_builtin_adapters()
    
    def _register_builtin_adapters(self):
        """èŒ…nMh"""
        try:
            # ößüeMª¯V
            from .openai_adapter import OpenAIAdapter
            from .claude_adapter import ClaudeAdapter
            
            self.register_adapter(LLMProvider.OPENAI, OpenAIAdapter)
            self.register_adapter(LLMProvider.CLAUDE, ClaudeAdapter)
            
            logger.info("…nMhèŒŒ")
        except ImportError as e:
            logger.warning(f"è…nMhüe1%: {e}")
    
    def register_adapter(self, provider: LLMProvider, adapter_class: Type[BaseLLMAdapter]):
        """èŒMh{
        
        Args:
            provider: LLMÐ›F
            adapter_class: Mh{
        """
        if not issubclass(adapter_class, BaseLLMAdapter):
            raise LLMAdapterError(f"Mh{Å{çêBaseLLMAdapter: {adapter_class}")
        
        self._adapters[provider] = adapter_class
        logger.info(f"MhèŒŸ: {provider.value} -> {adapter_class.__name__}")
    
    def create_adapter(self, config: ModelConfig, cache_key: Optional[str] = None) -> BaseLLMAdapter:
        """úMhž‹
        
        Args:
            config: !‹Mn
            cache_key: X.‚œÐ›Xž‹
            
        Returns:
            BaseLLMAdapter: Mhž‹
            
        Raises:
            LLMAdapterError: ú1%
        """
        # ŒÁMn
        config.validate()
        
        # Àå/&	ù”„Mh
        if config.provider not in self._adapters:
            raise LLMAdapterError(f"/„LLMÐ›F: {config.provider}")
        
        # ÀåX
        if cache_key and cache_key in self._instances:
            return self._instances[cache_key]
        
        # úMhž‹
        try:
            adapter_class = self._adapters[config.provider]
            adapter = adapter_class(config)
            
            # Xž‹
            if cache_key:
                self._instances[cache_key] = adapter
            
            logger.info(f"MhúŸ: {config.name} ({config.provider.value})")
            return adapter
            
        except Exception as e:
            logger.error(f"Mhú1%: {config.name}, ï: {e}")
            raise LLMAdapterError(f"Mhú1%: {e}") from e
    
    def get_cached_adapter(self, cache_key: str) -> Optional[BaseLLMAdapter]:
        """·ÖX„Mhž‹
        
        Args:
            cache_key: X.
            
        Returns:
            Optional[BaseLLMAdapter]: Mhž‹X(ÔÞNone
        """
        return self._instances.get(cache_key)
    
    def remove_cached_adapter(self, cache_key: str) -> bool:
        """ûdX„Mhž‹
        
        Args:
            cache_key: X.
            
        Returns:
            bool: /&Ÿûd
        """
        if cache_key in self._instances:
            adapter = self._instances.pop(cache_key)
            # ÕMhD
            try:
                import asyncio
                loop = asyncio.get_event_loop()
                if loop.is_running():
                    loop.create_task(adapter.cleanup())
                else:
                    asyncio.run(adapter.cleanup())
            except Exception as e:
                logger.warning(f"Mh1%: {e}")
            
            logger.info(f"XMhòûd: {cache_key}")
            return True
        
        return False
    
    async def cleanup_all_adapters(self):
        """@	X„Mh"""
        cleanup_tasks = []
        for cache_key, adapter in self._instances.items():
            cleanup_tasks.append(adapter.cleanup())
        
        if cleanup_tasks:
            await asyncio.gather(*cleanup_tasks, return_exceptions=True)
        
        self._instances.clear()
        logger.info("@	Mhò")
    
    def get_supported_providers(self) -> List[LLMProvider]:
        """·Ö/„Ð›Fh
        
        Returns:
            List[LLMProvider]: /„Ð›Fh
        """
        return list(self._adapters.keys())
    
    def is_provider_supported(self, provider: LLMProvider) -> bool:
        """Àå/&/šÐ›F
        
        Args:
            provider: LLMÐ›F
            
        Returns:
            bool: /&/
        """
        return provider in self._adapters
    
    def get_adapter_info(self) -> Dict[str, Dict[str, any]]:
        """·ÖMháo
        
        Returns:
            Dict[str, Dict[str, any]]: Mháo
        """
        info = {}
        
        # èŒ„Mh{áo
        for provider, adapter_class in self._adapters.items():
            info[provider.value] = {
                'class_name': adapter_class.__name__,
                'module': adapter_class.__module__,
                'cached_instances': 0
            }
        
        # ß¡Xž‹
        for cache_key, adapter in self._instances.items():
            provider_key = adapter.provider.value
            if provider_key in info:
                info[provider_key]['cached_instances'] += 1
        
        return info
    
    def __len__(self) -> int:
        """ÔÞX„Mhž‹pÏ"""
        return len(self._instances)
    
    def __contains__(self, cache_key: str) -> bool:
        """Àå/&X(šX.„Mh"""
        return cache_key in self._instances


# h@Mhå‚ž‹
_factory = None


def get_adapter_factory() -> LLMAdapterFactory:
    """·Öh@Mhå‚ž‹
    
    Returns:
        LLMAdapterFactory: Mhå‚ž‹
    """
    global _factory
    if _factory is None:
        _factory = LLMAdapterFactory()
    return _factory


def create_adapter(config: ModelConfig, cache_key: Optional[str] = None) -> BaseLLMAdapter:
    """¿wýpúMhž‹
    
    Args:
        config: !‹Mn
        cache_key: X.
        
    Returns:
        BaseLLMAdapter: Mhž‹
    """
    return get_adapter_factory().create_adapter(config, cache_key)


def get_cached_adapter(cache_key: str) -> Optional[BaseLLMAdapter]:
    """¿wýp·ÖX„Mhž‹
    
    Args:
        cache_key: X.
        
    Returns:
        Optional[BaseLLMAdapter]: Mhž‹
    """
    return get_adapter_factory().get_cached_adapter(cache_key)


async def cleanup_all_adapters():
    """¿wýp@	Mh"""
    await get_adapter_factory().cleanup_all_adapters()