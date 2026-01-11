import random
import asyncio
from playwright.async_api import Page


async def random_mouse_movement(page:Page):
        """Simulate realistic mouse movements with curves"""
        for _ in range(random.randint(2, 4)):
            # Generate bezier curve points
            start_x = random.randint(100, 500)
            start_y = random.randint(100, 400)
            end_x = random.randint(500, 900)
            end_y = random.randint(200, 600)
            
            # Move in steps to simulate curve
            steps = random.randint(5, 10)
            for i in range(steps):
                t = i / steps
                x = int(start_x + (end_x - start_x) * t)
                y = int(start_y + (end_y - start_y) * t)
                
                await page.mouse.move(x, y)
                await asyncio.sleep(random.uniform(0.01, 0.05))
                
async def random_scrolling(page:Page):
        """Perform human-like scrolling"""
        scroll_amount = random.randint(100, 500)
        
        # Smooth scroll with acceleration
        await page.evaluate(f"""
            (function() {{
                let scrolled = 0;
                const target = {scroll_amount};
                const duration = {random.randint(500, 1500)};
                const start = Date.now();
                
                function easeInOutQuad(t) {{
                    return t < 0.5 ? 2 * t * t : -1 + (4 - 2 * t) * t;
                }}
                
                function scroll() {{
                    const elapsed = Date.now() - start;
                    const progress = Math.min(elapsed / duration, 1);
                    const eased = easeInOutQuad(progress);
                    
                    window.scrollBy(0, (target - scrolled) * eased * 0.1);
                    scrolled += (target - scrolled) * eased * 0.1;
                    
                    if (progress < 1) {{
                        requestAnimationFrame(scroll);
                    }}
                }}
                
                scroll();
            }})();
        """)
        