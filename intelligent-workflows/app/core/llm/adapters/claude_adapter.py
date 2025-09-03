# -*- coding: utf-8 -*-
"""
ClaudeMh!W

d!Wž°†Anthropic Claude API„Mh/
- Claudeû!‹(
- AŒ^A
- ïŒÍÕ
- (ß¡ŒÑ§
"""

import asyncio
import logging
from typing import Dict, Any, Optional, List, AsyncGenerator
from datetime import datetime

from langchain_anthropic import ChatAnthropic
from anthropic import AsyncAnthropic

from .base import BaseLLMAdapter, GenerationRequest, GenerationResponse
from ..config import ModelConfig, LLMProvider
from ..exceptions import LLMAdapterError, LLMModelError

logger = logging.getLogger(__name__)


class ClaudeAdapter(BaseLLMAdapter):
    """ClaudeMh{
    
    ž°úŽAnthropic Claude API„LLMMh/
    - Claude-3û!‹
    - e(ŒA
    - ê¨ÍÕŒï
    - æÆ„(ß¡
    """
    
    def __init__(self, config: ModelConfig):
        """ËClaudeMh
        
        Args:
            config: !‹Mn
        """
        if config.provider != LLMProvider.CLAUDE:
            raise LLMAdapterError(f"MnÐ›F9M: {LLMProvider.CLAUDE}, žE{config.provider}")
        
        super().__init__(config)
        self._anthropic_client = None
        self._langchain_model = None
        
        # Claude!‹
‡¦ 
        self._context_lengths = {
            'claude-3-opus': 200000,
            'claude-3-sonnet': 200000,
            'claude-3-haiku': 200000,
            'claude-3.5-sonnet': 200000,
            'claude-instant': 100000
        }
    
    async def _initialize_client(self):
        """ËClaude¢7ï"""
        if not self.config.api_key:
            raise LLMAdapterError(":Anthropic APIÆ¥")
        
        # ËŸAnthropic¢7ï
        self._anthropic_client = AsyncAnthropic(
            api_key=self.config.api_key,
            base_url=self.config.base_url,
            timeout=self.config.timeout
        )
        
        # ËLangChain!‹
        self._langchain_model = ChatAnthropic(
            model_name=self.config.name,
            anthropic_api_key=self.config.api_key,
            temperature=self.config.temperature,
            max_tokens=self.config.max_tokens or 4096,
            timeout=self.config.timeout
        )
        
        logger.info(f"Claude¢7ïËŸ: {self.model_name}")
    
    def _get_model_context_length(self) -> int:
        """·Ö!‹
‡¦P6"""
        if hasattr(self.config, 'context_length') and self.config.context_length:
            return self.config.context_length
        
        for model_prefix, context_length in self._context_lengths.items():
            if self.model_name.startswith(model_prefix):
                return context_length
        
        return 100000  # ClaudeØ¤
‡¦
    
    async def _generate_impl(self, request: GenerationRequest, request_id: str) -> GenerationResponse:
        """ž°‡,"""
        try:
            # Æ÷BÂp
            params = self._prepare_request_params(request)
            
            # (Anthropic API
            response = await self._anthropic_client.messages.create(**params)
            
            # ãÍ”
            content = ""
            if response.content and len(response.content) > 0:
                content = response.content[0].text if hasattr(response.content[0], 'text') else str(response.content[0])
            
            usage = {
                'input_tokens': response.usage.input_tokens if response.usage else 0,
                'output_tokens': response.usage.output_tokens if response.usage else 0,
                'total_tokens': (response.usage.input_tokens + response.usage.output_tokens) if response.usage else 0
            }
            
            return GenerationResponse(
                content=content,
                model=response.model,
                usage=usage,
                request_id=request_id,
                timestamp=datetime.now().isoformat(),
                metadata={
                    'stop_reason': response.stop_reason,
                    'response_id': response.id,
                    'stop_sequence': response.stop_sequence
                }
            )
            
        except Exception as e:
            logger.error(f"Claude‡,1%: {e}")
            raise LLMModelError(f"Claude‡,1%: {e}") from e
    
    async def _generate_stream_impl(self, request: GenerationRequest, request_id: str) -> AsyncGenerator[str, None]:
        """ž°A"""
        try:
            # Æ÷BÂp
            params = self._prepare_request_params(request, stream=True)
            
            # (AAPI
            stream = await self._anthropic_client.messages.stream(**params)
            
            async with stream as stream:
                async for text in stream.text_stream:
                    if text:
                        yield text
                        
        except Exception as e:
            logger.error(f"ClaudeA1%: {e}")
            raise LLMModelError(f"ClaudeA1%: {e}") from e
    
    def _prepare_request_params(self, request: GenerationRequest, stream: bool = False) -> Dict[str, Any]:
        """ÆAnthropic API÷BÂp"""
        # Claude(„ˆo<
        messages = [{"role": "user", "content": request.prompt}]
        
        # ú@Âp
        params = {
            "model": request.model_name or self.model_name,
            "messages": messages,
            "max_tokens": request.max_tokens or self.config.max_tokens or 4096
        }
        
        if stream:
            params["stream"] = True
        
        # ï	Âp
        if request.temperature is not None:
            params["temperature"] = request.temperature
        elif self.config.temperature is not None:
            params["temperature"] = self.config.temperature
        
        if request.top_p is not None:
            params["top_p"] = request.top_p
        elif self.config.top_p is not None:
            params["top_p"] = self.config.top_p
        
        if request.stop is not None:
            params["stop_sequences"] = request.stop
        elif self.config.stop is not None:
            params["stop_sequences"] = self.config.stop
        
        return params
    
    async def _cleanup_client(self):
        """¢7ïD"""
        if self._anthropic_client:
            await self._anthropic_client.close()
            self._anthropic_client = None
        
        self._langchain_model = None
    
    def get_model_info(self) -> Dict[str, Any]:
        """·Ö!‹áo"""
        info = super().get_model_info()
        info.update({
            'context_length': self._get_model_context_length(),
            'supports_streaming': True,
            'supports_vision': 'claude-3' in self.model_name,  # Claude-3/ÆÉ
            'api_version': 'v1'
        })
        return info
    
    async def validate_api_key(self) -> bool:
        """ŒÁAPIÆ¥	H'"""
        try:
            if not self._anthropic_client:
                await self._initialize_client()
            
            # €UKÕAPIÆ¥
            test_params = {
                "model": self.model_name,
                "messages": [{"role": "user", "content": "Hi"}],
                "max_tokens": 1
            }
            
            await self._anthropic_client.messages.create(**test_params)
            return True
        except Exception as e:
            logger.error(f"APIÆ¥ŒÁ1%: {e}")
            return False