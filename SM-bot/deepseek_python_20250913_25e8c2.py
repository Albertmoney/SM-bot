import re
import sqlite3
from datetime import datetime, timedelta
from typing import List, Dict, Optional, Tuple
import asyncio
import aiohttp
from aiohttp import web
import json

class TradeMessage:
    """交易消息类"""
    def __init__(self, strategy: str, stock: str, action: str, 
                 prev_position: float, curr_position: float, 
                 price: float, timestamp: datetime, message_id: str):
        self.strategy = strategy
        self.stock = stock
        self.action = action  # "增仓" or "减仓"
        self.prev_position = prev_position
        self.curr_position = curr_position
        self.price = price
        self.timestamp = timestamp
        self.message_id = message_id
        
        # 计算变化百分比
        if prev_position > 0:
            self.change_percent = (curr_position - prev_position) / prev_position * 100
        else:
            self.change_percent = float('inf') if curr_position > 0 else 0
    
    def __str__(self):
        return f"{self.timestamp.strftime('%Y-%m-%d %H:%M:%S')} " \
               f"{self.strategy} {self.stock} {self.action} " \
               f"{self.prev_position}%→{self.curr_position}% " \
               f"({self.change_percent:+.1f}%) price: ${self.price:.3f}"
    
    def to_dict(self):
        """转换为字典格式"""
        return {
            "strategy": self.strategy,
            "stock": self.stock,
            "action": self.action,
            "prev_position": self.prev_position,
            "curr_position": self.curr_position,
            "change_percent": self.change_percent,
            "price": self.price,
            "timestamp": self.timestamp.isoformat(),
            "message_id": self.message_id
        }

class TradeMessageParser:
    """交易消息解析器"""
    
    @staticmethod
    def parse_message(message: str) -> Optional[TradeMessage]:
        """
        解析单条交易消息
        格式示例: 【一骑绝尘H】中芯国际 增仓 35%→40% (+14.3%) price: $60.050 2025-09-11 09:31:04, 243070710
        """
        # 正则表达式匹配消息格式
        pattern = r"【(.*?)】\s*(\S+)\s*(增仓|减仓)\s*([\d.]+)%→([\d.]+)%\s*(?:\(([+-]?\d+\.\d+)%)?\)?\s*price:\s*\$\s*([\d.]+)\s*(\d{4}-\d{2}-\d{2}\s*\d{2}:\d{2}:\d{2}),\s*(\d+)"
        match = re.search(pattern, message)
        
        if not match:
            return None
        
        try:
            strategy = match.group(1)
            stock = match.group(2)
            action = match.group(3)
            prev_position = float(match.group(4))
            curr_position = float(match.group(5))
            price = float(match.group(7))
            timestamp = datetime.strptime(match.group(8), "%Y-%m-%d %H:%M:%S")
            message_id = match.group(9)
            
            return TradeMessage(strategy, stock, action, prev_position, 
                               curr_position, price, timestamp, message_id)
        except (ValueError, IndexError) as e:
            print(f"解析消息时出错: {e}")
            return None
    
    @staticmethod
    def parse_messages(messages: List[str]) -> List[TradeMessage]:
        """解析多条消息"""
        parsed_messages = []
        for msg in messages:
            parsed = TradeMessageParser.parse_message(msg)
            if parsed:
                parsed_messages.append(parsed)
        return parsed_messages

class DatabaseManager:
    """数据库管理类"""
    
    def __init__(self, db_path: str = "trades.db"):
        self.db_path = db_path
        self.init_db()
    
    def init_db(self):
        """初始化数据库"""
        conn = sqlite3.connect(self.db_path)
        cursor = conn.cursor()
        
        # 创建交易记录表
        cursor.execute('''
            CREATE TABLE IF NOT EXISTS trades (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                strategy TEXT NOT NULL,
                stock TEXT NOT NULL,
                action TEXT NOT NULL,
                prev_position REAL NOT NULL,
                curr_position REAL NOT NULL,
                change_percent REAL NOT NULL,
                price REAL NOT NULL,
                timestamp DATETIME NOT NULL,
                message_id TEXT UNIQUE NOT NULL,
                created_at DATETIME DEFAULT CURRENT_TIMESTAMP
            )
        ''')
        
        # 创建股票最新仓位表
        cursor.execute('''
            CREATE TABLE IF NOT EXISTS stock_positions (
                stock TEXT PRIMARY KEY,
                strategy TEXT NOT NULL,
                position REAL NOT NULL,
                last_updated DATETIME NOT NULL,
                created_at DATETIME DEFAULT CURRENT_TIMESTAMP
            )
        ''')
        
        # 创建策略表
        cursor.execute('''
            CREATE TABLE IF NOT EXISTS strategies (
                name TEXT PRIMARY KEY,
                description TEXT,
                created_at DATETIME DEFAULT CURRENT_TIMESTAMP
            )
        ''')
        
        conn.commit()
        conn.close()
    
    def save_trade(self, trade: TradeMessage) -> bool:
        """保存交易记录"""
        try:
            conn = sqlite3.connect(self.db_path)
            cursor = conn.cursor()
            
            # 插入交易记录
            cursor.execute('''
                INSERT OR IGNORE INTO trades 
                (strategy, stock, action, prev_position, curr_position, change_percent, price, timestamp, message_id)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
            ''', (
                trade.strategy, trade.stock, trade.action, trade.prev_position, 
                trade.curr_position, trade.change_percent, trade.price, 
                trade.timestamp.isoformat(), trade.message_id
            ))
            
            # 更新股票最新仓位
            cursor.execute('''
                INSERT OR REPLACE INTO stock_positions 
                (stock, strategy, position, last_updated)
                VALUES (?, ?, ?, ?)
            ''', (trade.stock, trade.strategy, trade.curr_position, trade.timestamp.isoformat()))
            
            conn.commit()
            conn.close()
            return True
        except Exception as e:
            print(f"保存交易记录时出错: {e}")
            return False
    
    def get_latest_positions(self) -> Dict[str, float]:
        """获取所有股票的最新仓位"""
        conn = sqlite3.connect(self.db_path)
        cursor = conn.cursor()
        
        cursor.execute('SELECT stock, position FROM stock_positions')
        positions = {row[0]: row[1] for row in cursor.fetchall()}
        
        conn.close()
        return positions
    
    def get_strategy_positions(self, strategy: str) -> Dict[str, float]:
        """获取指定策略的股票仓位"""
        conn = sqlite3.connect(self.db_path)
        cursor = conn.cursor()
        
        cursor.execute(
            'SELECT stock, position FROM stock_positions WHERE strategy = ?',
            (strategy,)
        )
        positions = {row[0]: row[1] for row in cursor.fetchall()}
        
        conn.close()
        return positions
    
    def get_trade_history(self, limit: int = 100) -> List[Dict]:
        """获取交易历史"""
        conn = sqlite3.connect(self.db_path)
        cursor = conn.cursor()
        
        cursor.execute('''
            SELECT strategy, stock, action, prev_position, curr_position, 
                   change_percent, price, timestamp, message_id
            FROM trades 
            ORDER BY timestamp DESC 
            LIMIT ?
        ''', (limit,))
        
        columns = [col[0] for col in cursor.description]
        trades = [dict(zip(columns, row)) for row in cursor.fetchall()]
        
        conn.close()
        return trades

class NotificationManager:
    """通知管理类"""
    
    def __init__(self):
        self.subscribers = {}  # 存储订阅者信息
    
    def subscribe(self, user_id: str, notification_types: List[str]):
        """订阅通知"""
        self.subscribers[user_id] = notification_types
    
    def unsubscribe(self, user_id: str):
        """取消订阅"""
        if user_id in self.subscribers:
            del self.subscribers[user_id]
    
    async def send_notification(self, trade: TradeMessage):
        """发送通知"""
        # 这里可以实现发送到不同平台的通知
        # 例如: 邮件、短信、微信、钉钉等
        
        notification_text = f"交易提醒: {trade}"
        print(f"发送通知: {notification_text}")
        
        # 在实际应用中，这里应该调用相应的API发送通知
        # 例如:
        # await self.send_dingtalk_message(notification_text)
        # await self.send_wechat_message(notification_text)
        # await self.send_email(notification_text)
    
    async def send_dingtalk_message(self, message: str):
        """发送钉钉消息"""
        # 实现钉钉机器人API调用
        pass
    
    async def send_wechat_message(self, message: str):
        """发送微信消息"""
        # 实现微信机器人API调用
        pass
    
    async def send_email(self, message: str, subject: str = "股票交易提醒"):
        """发送邮件"""
        # 实现邮件发送功能
        pass

class StockTradingBot:
    """股票交易机器人"""
    
    def __init__(self):
        self.db_manager = DatabaseManager()
        self.notification_manager = NotificationManager()
        self.parser = TradeMessageParser()
        
        # 监控配置
        self.monitor_thresholds = {
            "large_trade": 10.0,  # 大额交易阈值（百分比）
            "price_alert": 0.05,  # 价格变动提醒阈值（百分比）
        }
    
    async def process_message(self, message: str):
        """处理单条消息"""
        trade = self.parser.parse_message(message)
        if not trade:
            print(f"无法解析消息: {message}")
            return False
        
        # 保存到数据库
        success = self.db_manager.save_trade(trade)
        if not success:
            print("保存交易记录失败")
            return False
        
        # 检查是否需要发送通知
        if self.should_notify(trade):
            await self.notification_manager.send_notification(trade)
        
        return True
    
    def should_notify(self, trade: TradeMessage) -> bool:
        """判断是否需要发送通知"""
        # 大额交易提醒
        if abs(trade.change_percent) >= self.monitor_thresholds["large_trade"]:
            return True
        
        # 这里可以添加其他通知条件
        # 例如特定股票、特定策略的交易
        
        return False
    
    def get_latest_positions(self) -> Dict[str, float]:
        """获取最新仓位"""
        return self.db_manager.get_latest_positions()
    
    def get_strategy_positions(self, strategy: str) -> Dict[str, float]:
        """获取策略仓位"""
        return self.db_manager.get_strategy_positions(strategy)
    
    def get_trade_history(self, limit: int = 100) -> List[Dict]:
        """获取交易历史"""
        return self.db_manager.get_trade_history(limit)
    
    def analyze_strategy_performance(self, strategy: str, days: int = 30) -> Dict:
        """分析策略表现"""
        # 这里可以实现策略回测和表现分析
        # 返回策略的收益率、胜率等指标
        return {"strategy": strategy, "return": 0.12, "win_rate": 0.65}
    
    async def monitor_market(self):
        """监控市场变化"""
        # 这里可以实现实时市场监控
        # 例如价格波动提醒、异常交易检测等
        while True:
            # 模拟市场监控
            await asyncio.sleep(60)  # 每分钟检查一次
            print("执行市场监控...")
            
            # 检查价格变动
            # 检查异常交易模式
            # 发送定期报告

# Web API 服务
class WebAPI:
    """Web API 服务"""
    
    def __init__(self, bot: StockTradingBot):
        self.bot = bot
        self.app = web.Application()
        self.setup_routes()
    
    def setup_routes(self):
        """设置API路由"""
        self.app.router.add_get('/api/positions', self.get_positions)
        self.app.router.add_get('/api/positions/{strategy}', self.get_strategy_positions)
        self.app.router.add_get('/api/trades', self.get_trades)
        self.app.router.add_post('/api/message', self.process_message)
    
    async def get_positions(self, request):
        """获取所有仓位"""
        positions = self.bot.get_latest_positions()
        return web.json_response(positions)
    
    async def get_strategy_positions(self, request):
        """获取策略仓位"""
        strategy = request.match_info['strategy']
        positions = self.bot.get_strategy_positions(strategy)
        return web.json_response(positions)
    
    async def get_trades(self, request):
        """获取交易历史"""
        limit = int(request.query.get('limit', 100))
        trades = self.bot.get_trade_history(limit)
        return web.json_response(trades)
    
    async def process_message(self, request):
        """处理消息"""
        data = await request.json()
        message = data.get('message', '')
        
        success = await self.bot.process_message(message)
        
        return web.json_response({
            'success': success,
            'message': 'Message processed' if success else 'Failed to process message'
        })
    
    async def run(self, host: str = 'localhost', port: int = 8080):
        """运行Web服务器"""
        runner = web.AppRunner(self.app)
        await runner.setup()
        
        site = web.TCPSite(runner, host, port)
        await site.start()
        
        print(f"Web服务器已启动，访问地址: http://{host}:{port}")
        
        # 保持服务器运行
        await asyncio.Event().wait()

# 命令行界面
async def command_line_interface(bot: StockTradingBot):
    """命令行界面"""
    while True:
        print("\n=== 股票交易监控机器人 ===")
        print("1. 输入交易消息")
        print("2. 查看最新仓位")
        print("3. 查看策略仓位")
        print("4. 查看交易历史")
        print("5. 分析策略表现")
        print("6. 退出")
        
        choice = input("请选择操作: ")
        
        if choice == '1':
            message = input("请输入交易消息: ")
            success = await bot.process_message(message)
            if success:
                print("消息处理成功")
            else:
                print("消息处理失败")
        
        elif choice == '2':
            positions = bot.get_latest_positions()
            print("\n最新仓位:")
            for stock, position in positions.items():
                print(f"{stock}: {position}%")
        
        elif choice == '3':
            strategy = input("请输入策略名称: ")
            positions = bot.get_strategy_positions(strategy)
            print(f"\n{strategy}策略仓位:")
            for stock, position in positions.items():
                print(f"{stock}: {position}%")
        
        elif choice == '4':
            limit = input("请输入显示条数 (默认100): ")
            limit = int(limit) if limit.isdigit() else 100
            trades = bot.get_trade_history(limit)
            print(f"\n最近{limit}条交易记录:")
            for trade in trades:
                print(f"{trade['timestamp']} {trade['strategy']} {trade['stock']} "
                      f"{trade['action']} {trade['prev_position']}%→{trade['curr_position']}%")
        
        elif choice == '5':
            strategy = input("请输入策略名称: ")
            days = input("请输入分析天数 (默认30): ")
            days = int(days) if days.isdigit() else 30
            result = bot.analyze_strategy_performance(strategy, days)
            print(f"\n{strategy}策略表现 ({days}天):")
            print(f"收益率: {result['return']*100:.2f}%")
            print(f"胜率: {result['win_rate']*100:.2f}%")
        
        elif choice == '6':
            print("再见!")
            break
        
        else:
            print("无效选择，请重新输入")

async def main():
    """主函数"""
    # 创建机器人实例
    bot = StockTradingBot()
    
    # 启动市场监控
    monitor_task = asyncio.create_task(bot.monitor_market())
    
    # 启动Web API
    web_api = WebAPI(bot)
    web_task = asyncio.create_task(web_api.run())
    
    # 启动命令行界面
    cli_task = asyncio.create_task(command_line_interface(bot))
    
    # 等待所有任务完成
    await asyncio.gather(monitor_task, web_task, cli_task)

if __name__ == "__main__":
    # 运行主程序
    asyncio.run(main())