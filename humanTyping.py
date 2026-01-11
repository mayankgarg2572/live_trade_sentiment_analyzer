import random
import asyncio

from playwright.async_api import Page

async def human_like_typing(page: Page, selector: str, text: str):
        """Type text with human-like delays"""
        print("Inside human_like_typing")
        element = page.locator(selector)
        await element.click()
        
        for char in text:
            await element.type(char, delay=random.randint(150, 200))
            
            # Occasional pauses
            if random.random() < 0.1:
                await asyncio.sleep(random.uniform(0.5, 1.5))