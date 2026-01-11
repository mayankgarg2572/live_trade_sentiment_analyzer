import asyncio
import random
import os, datetime
import json
from playwright.async_api import Page, BrowserContext
from playwright.async_api import async_playwright

from utility import browser_args, context_viewports, context_user_agents, context_extra_http_headers, page_init_script

from utility import config_file_path, cookies_file_path

async def generateRandom(lis:list) -> object:
    return random.choice(lis)



async def run():
    async with async_playwright() as p:
        browser =  await p.chromium.launch(
            headless=False,
            args = browser_args,
            ignore_default_args = ['--enable-automation'],
            chromium_sandbox  =  False
        )
        user_agent  = await generateRandom(context_user_agents)
        context =  await browser.new_context(
            viewport = await generateRandom(context_viewports),
            user_agent =  user_agent,
            locale = 'en-US',
            timezone_id = 'America/New_York',
            permissions = ['geolocation', 'notifications'],
            geolocation = {'latitude': 40.7128, 'longitude': -74.0060 },
            color_scheme='light',
            reduced_motion='no-preference',
            forced_colors = 'none',
            accept_downloads = False,
            has_touch = False,
            is_mobile = False,
            device_scale_factor=1.0,
            extra_http_headers = context_extra_http_headers
        )

        # Apply stealth mode if available
        try:
            from playwright_stealth import Stealth
            stealth = Stealth()
            await stealth.apply_stealth_async(context)
            print("Stealth Mode added")
        except Exception as e:
            print("Error in stealth mode:", e)
            pass  # Stealth mode optional



        page =  await context.new_page()
        print(type(page))
        await page.add_init_script(page_init_script)

        try:
            client = await page.context.new_cdp_session(page)
            await client.send('Network.setUserAgentOverride', {
                'userAgent': user_agent,
                'acceptLanguage': 'en-US,en;q=0.9',
                'platform': 'Win32'
            })
            print("Chrome Developer Tool Protocol Manually Added")
        except:
            pass

        # await page.goto("https://x.com", wait_until="networkidle")
        await page.goto("https://x.com", wait_until="load")  # Seems to be working best only move forward if all the content get loaded
        
        # await page.goto("https://x.com", wait_until="domcontentloaded")
        # await page.wait_for_load_state("load")


        # To be specifically wait for a element to get loaded have a time out of 30 sec, can pass timeout param as well.
        # await page.wait_for_selector("title") #Actually there is nothing like a titlte in the site so need to be commented out

        print("Title:", await page.title())

        await asyncio.sleep(5)

        await browser.close()