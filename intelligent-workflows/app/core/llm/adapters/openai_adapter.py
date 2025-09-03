# -*- coding: utf-8 -*-
"""
OpenAIMh!W

d!Wž°†OpenAI API„Mh/
- GPTû!‹(
- AŒ^A
- ïŒÍÕ
- (ß¡ŒÑ§
"""

import asyncio
import logging
from typing import Dict, Any, Optional, List, AsyncGenerator
from datetime import datetime

from langchain_openai import ChatOpenAI
from langchain_core.messages import HumanMessage
from openai import AsyncOpenAI
from openai.types.chat import ChatCompletion, ChatCompletionChunk

from .base import BaseLLMAdapter, GenerationRequest, GenerationResponse
from ..config import ModelConfig, LLMProvider
from ..exceptions import LLMAdapterError, LLMModelError

logger = logging.getLogger(__name__)


class OpenAIAdapter(BaseLLMAdapter):
    """OpenAIMh{
    
    ž°úŽOpenAI API„LLMMh/
    - GPT-3.5GPT-4I!‹
    - e(ŒA
    - ê¨ÍÕŒï
    - æÆ„(ß¡
    """
    
    def __init__(self, config: ModelConfig):
        """ËOpenAIMh
        
        Args:
            config: !‹Mn
        """
        if config.provider != LLMProvider.OPENAI:
            raise LLMAdapterError(f"MnÐ›F9M: {LLMProvider.OPENAI}, žE{config.provider}")
        
        super().__init__(config)
        self._openai_client = None
        self._langchain_model = None
        
        # OpenAI!‹
‡¦ 
        self._context_lengths = {
            'gpt-3.5-turbo': 16385,
            'gpt-3.5-turbo-16k': 16385,
            'gpt-4': 8192,
            'gpt-4-32k': 32768,
            'gpt-4-turbo': 128000,
            'gpt-4-turbo-preview': 128000,
            'gpt-4o': 128000,
            'gpt-4o-mini': 128000
        }
    
    async def _initialize_client(self):
        """ËOpenAI¢7ï"""
        if not self.config.api_key:
            raise LLMAdapterError(":OpenAI APIÆ¥")
        
        # ËŸOpenAI¢7ï
        self._openai_client = AsyncOpenAI(
            api_key=self.config.api_key,
            base_url=self.config.base_url,
            timeout=self.config.timeout
        )
        
        # ËLangChain!‹(ŽÐ›Ÿý	
        self._langchain_model = ChatOpenAI(
            model_name=self.config.name,
            openai_api_key=self.config.api_key,
            openai_api_base=self.config.base_url,
            temperature=self.config.temperature,
            max_tokens=self.config.max_tokens,
            top_p=self.config.top_p,
            frequency_penalty=self.config.frequency_penalty,
            presence_penalty=self.config.presence_penalty,
            request_timeout=self.config.timeout
        )
        
        logger.info(f"OpenAI¢7ïËŸ: {self.model_name}")
    
    def _get_model_context_length(self) -> int:
        """·Ö!‹
‡¦P6"""
        # H(Mn-„<
        if hasattr(self.config, 'context_length') and self.config.context_length:
            return self.config.context_length
        
        # Î„šI -·Ö
        for model_prefix, context_length in self._context_lengths.items():
            if self.model_name.startswith(model_prefix):
                return context_length
        
        # Ø¤<
        return 4096
    
    async def _generate_impl(self, request: GenerationRequest, request_id: str) -> GenerationResponse:
        """ž°‡,"""
        try:
            # Æ÷BÂp
            params = self._prepare_request_params(request)
            
            # (OpenAI API
            response: ChatCompletion = await self._openai_client.chat.completions.create(**params)
            
            # ãÍ”
            content = response.choices[0].message.content or ""
            usage = {
                'prompt_tokens': response.usage.prompt_tokens if response.usage else 0,
                'completion_tokens': response.usage.completion_tokens if response.usage else 0,
                'total_tokens': response.usage.total_tokens if response.usage else 0
            }
            
            return GenerationResponse(
                content=content,
                model=response.model,
                usage=usage,
                request_id=request_id,
                timestamp=datetime.now().isoformat(),
                metadata={
                    'finish_reason': response.choices[0].finish_reason,
                    'response_id': response.id,
                    'system_fingerprint': response.system_fingerprint
                }
            )
            
        except Exception as e:
            logger.error(f"OpenAI‡,1%: {e}")
            raise LLMModelError(f"OpenAI‡,1%: {e}") from e
    
    async def _generate_stream_impl(self, request: GenerationRequest, request_id: str) -> AsyncGenerator[str, None]:
        """ž°A"""
        try:
            # Æ÷BÂp
            params = self._prepare_request_params(request, stream=True)
            
            # (AAPI
            stream = await self._openai_client.chat.completions.create(**params)
            
            async for chunk in stream:
                chunk: ChatCompletionChunk
                if chunk.choices and chunk.choices[0].delta.content:
                    yield chunk.choices[0].delta.content
                    
        except Exception as e:
            logger.error(f"OpenAIA1%: {e}")
            raise LLMModelError(f"OpenAIA1%: {e}") from e
    
    def _prepare_request_params(self, request: GenerationRequest, stream: bool = False) -> Dict[str, Any]:
        """ÆOpenAI API÷BÂp"""
        # „úˆo<
        messages = [{"role": "user", "content": request.prompt}]
        
        # ú@Âp
        params = {
            "model": request.model_name or self.model_name,
            "messages": messages,
            "stream": stream
        }
        
        # ï	Âp
        if request.temperature is not None:
            params["temperature"] = request.temperature
        elif self.config.temperature is not None:
            params["temperature"] = self.config.temperature
        
        if request.max_tokens is not None:
            params["max_tokens"] = request.max_tokens
        elif self.config.max_tokens is not None:
            params["max_tokens"] = self.config.max_tokens
        
        if request.top_p is not None:
            params["top_p"] = request.top_p
        elif self.config.top_p is not None:
            params["top_p"] = self.config.top_p
        
        if request.frequency_penalty is not None:
            params["frequency_penalty"] = request.frequency_penalty
        elif self.config.frequency_penalty is not None:
            params["frequency_penalty"] = self.config.frequency_penalty
        
        if request.presence_penalty is not None:
            params["presence_penalty"] = request.presence_penalty
        elif self.config.presence_penalty is not None:
            params["presence_penalty"] = self.config.presence_penalty
        
        if request.stop is not None:
            params["stop"] = request.stop
        elif self.config.stop is not None:
            params["stop"] = self.config.stop
        
        return params
    
    async def _cleanup_client(self):
        """¢7ïD"""
        if self._openai_client:
            await self._openai_client.close()
            self._openai_client = None
        
        self._langchain_model = None
    
    def get_model_info(self) -> Dict[str, Any]:
        """·Ö!‹áo"""
        info = super().get_model_info()
        info.update({
            'context_length': self._get_model_context_length(),
            'supports_streaming': True,
            'supports_function_calling': True,  # GPT!‹/ýp(
            'api_version': 'v1'
        })
        return info
    
    async def get_available_models(self) -> List[Dict[str, Any]]:
        """·Öï(!‹h"""
        try:
            if not self._openai_client:
                await self._initialize_client()
            
            models = await self._openai_client.models.list()
            return [
                {
                    'id': model.id,
                    'created': model.created,
                    'owned_by': model.owned_by
                }
                for model in models.data
                if 'gpt' in model.id  # êÔÞGPT!‹
            ]
        except Exception as e:
            logger.error(f"·Öï(!‹1%: {e}")
            return []
    
    async def estimate_cost(self, prompt: str, completion: str = "") -> Dict[str, float]:
        """0—API(,úŽtokenpÏ	
        
        Args:
            prompt: “eÐ:
            completion: …¹
            
        Returns:
            Dict[str, float]: ,0—
        """
        from ..utils import count_tokens
        
        prompt_tokens = count_tokens(prompt, self.model_name)
        completion_tokens = count_tokens(completion, self.model_name) if completion else 0
        
        # OpenAIš÷:‹÷<žE÷<ïýØ	
        pricing = {
            'gpt-3.5-turbo': {'prompt': 0.0015 / 1000, 'completion': 0.002 / 1000},
            'gpt-4': {'prompt': 0.03 / 1000, 'completion': 0.06 / 1000},
            'gpt-4-turbo': {'prompt': 0.01 / 1000, 'completion': 0.03 / 1000}
        }
        
        # ·Öš÷áo
        model_pricing = pricing.get(self.model_name, pricing['gpt-3.5-turbo'])
        
        prompt_cost = prompt_tokens * model_pricing['prompt']
        completion_cost = completion_tokens * model_pricing['completion']
        total_cost = prompt_cost + completion_cost
        
        return {
            'prompt_tokens': prompt_tokens,
            'completion_tokens': completion_tokens,
            'total_tokens': prompt_tokens + completion_tokens,
            'prompt_cost_usd': prompt_cost,
            'completion_cost_usd': completion_cost,
            'total_cost_usd': total_cost
        }
    
    async def validate_api_key(self) -> bool:
        """ŒÁAPIÆ¥	H'"""
        try:
            if not self._openai_client:
                await self._initialize_client()
            
            # Õ·Ö!‹heŒÁAPIÆ¥
            await self._openai_client.models.list()
            return True
        except Exception as e:
            logger.error(f"APIÆ¥ŒÁ1%: {e}")
            return False