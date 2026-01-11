import os, datetime
import json
from playwright.async_api import Page, BrowserContext

from humanTyping import human_like_typing
from utility import config_file_path, cookies_file_path, human_like_delay


async def load_cookies(context: BrowserContext) -> bool:
    print("Inside load_cookies")
    try:
        if not os.path.exists(config_file_path):
            print("\n No config file found")
            return False
        with open(config_file_path, 'r') as f:
            configs = json.load(f)
        session_time = datetime.fromisoformat(configs['timestamp'])
        if (datetime.now()-session_time).days > 7:
            print("\n Session too old, manual login required")
            return False
        if 'cookies' in configs:
            await context.add_cookies(configs['cookies'])
        print("Cookies Successfully Loaded")
        return True
    except Exception as e:
        print("Error loading cookies:", e)
        return False


async def login(page: Page, context: BrowserContext):
    print("Inside login function")
    # // need to first access if I am already in loged in state or logout state 
    try:
        session_loaded =  await load_cookies(context)

        await page.goto('https://twitter.com/home', wait_until="networkidle")

        await page.wait_for_load_state('load')

        await human_like_delay(page, 15, 20)

        current_url = page.url
        if session_loaded and 'home' in current_url and '/login' not in current_url:
            print("Already logged in")
            return True
        
        print("\nMannual Login required")

        await mannual_login(page)
        return True

    except Exception as e:
        print("Error during Login:", str(e))


async def  mannual_login(page: Page):
    print("Inside mannual login")
    try: 
        await page.goto("https://twitter.com/i/flow/login", wait_until = 'networkidle')

        await page.wait_for_selector('input[name="text"]')
        username =  os.getenv('TWITTER_USERNAME', '')
        password = os.getenv('TWITTER_PASSWORD', '')

        await human_like_typing(page=page, selector='input[name="text"]', text=username)

        await page.keyboard.press('Enter')
    
        await page.wait_for_selector('input[name="password"]')

        # 5. Type password
        await human_like_typing(page=page, selector='input[name="password"]', text=password)

        # 6. Submit login
        await page.keyboard.press("Enter")

        return True
    except Exception as e:
        print("Error During Mannual Login:", e)
        return False


async def save_cookies(context: BrowserContext, page: Page) -> bool:
    print("Inside save_cookies")
    try:
        
        cookies =  await context.cookies()
        user_agent = await Page.evaluate('()=>navigator.userAgent')
        storage_state = await context.storage_state()

        config_obj = {
            'cookies': cookies,
            'user-agent': user_agent,
            'storage_state': storage_state,
            'timestamp': datetime.now().isoformat()
        }
        with open(config_file_path, 'r') as f:
            json.dump(config_obj, f, indent = 2)
        
        print("Session Saved Successfuly")

        return True
    except Exception as e:
        print("Error Saving the session details: ", str(e))
        return False



