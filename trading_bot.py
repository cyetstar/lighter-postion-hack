#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
Lighter交易机器人
功能：
- 指定现货和期货交易对（可多个）
- 按指定间隔时间执行交易
- 现货限价单：当前价格 - 价格偏移%
- 期货限价单做空：当前价格 + 价格偏移%
- 立即取消所有限价单
- 循环执行直至脚本停止
"""

import time
import signal
import sys
import logging
import json
import asyncio
import threading
import os
from typing import List, Optional
from lighter import ApiClient, Configuration
from lighter.api import OrderApi, TransactionApi
from lighter.models import Order, RespSendTx
from lighter.signer_client import SignerClient
from dotenv import load_dotenv

# 加载 .env 文件
load_dotenv()


def get_env_list(key: str, default: str = "") -> list:
    """从环境变量读取列表，支持逗号分隔的字符串"""
    value = os.getenv(key, default)
    if not value:
        return []
    # 移除空格并按逗号分割
    return [item.strip() for item in value.split(",") if item.strip()]


def get_env_int(key: str, default: int = 0) -> int:
    """从环境变量读取整数"""
    value = os.getenv(key)
    if value is None:
        return default
    try:
        return int(value)
    except ValueError:
        return default


def get_env_float(key: str, default: float = 0.0) -> float:
    """从环境变量读取浮点数"""
    value = os.getenv(key)
    if value is None:
        return default
    try:
        return float(value)
    except ValueError:
        return default


# 配置日志
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(levelname)s - %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
logger = logging.getLogger(__name__)

# 全局变量，用于优雅退出
running = True


def signal_handler(sig, frame):
    """处理退出信号"""
    global running
    logger.info("收到停止信号，正在优雅退出...")
    running = False
    sys.exit(0)


class TradingBot:
    """交易机器人类"""

    def __init__(
        self,
        api_key: str,
        api_secret: str,
        account_index: int,
        api_key_index: int,
        spot_pairs: List[str],
        perp_pairs: List[str],
        interval: int,
        price_offset_percent: float,
        spot_quantity: float = 0.001,
        perp_quantity: float = 0.001,
    ):
        """
        初始化交易机器人

        Args:
            api_key: API密钥
            api_secret: API密钥
            spot_pairs: 现货交易对列表，例如 ['BTC/USDT', 'ETH/USDT']
            perp_pairs: 期货交易对列表，例如 ['BTC-PERP', 'ETH-PERP']
            interval: 间隔时间（秒）
            price_offset_percent: 价格偏移量百分比，例如 0.5 表示 0.5%
            spot_quantity: 现货订单数量
            perp_quantity: 期货订单数量
        """
        # 保存配置
        self.api_key = api_key
        self.api_secret = api_secret
        self.account_index = account_index
        self.api_key_index = api_key_index
        self.spot_pairs = spot_pairs
        self.perp_pairs = perp_pairs
        self.interval = interval
        self.price_offset = price_offset_percent / 100.0  # 转换为小数
        self.spot_quantity = spot_quantity
        self.perp_quantity = perp_quantity

        # 交易对名称到market_id的映射
        self.market_id_map = {}  # {symbol: market_id}
        self.market_info_map = {}  # {symbol: OrderBook} 保存完整的market信息

        # 客户端订单索引（用于区分不同的订单）
        self.client_order_index = 0

        # API客户端和SignerClient（延迟初始化，需要在异步上下文中初始化）
        self._api_client = None
        self._order_api = None
        self._transaction_api = None
        self._signer_client = None
        self._loop = None
        self._loop_thread = None

        # 保存配置用于初始化
        self._configuration = Configuration()
        self._configuration.api_key["X-API-KEY"] = self.api_key
        self._configuration.api_key["X-API-SECRET"] = self.api_secret
        self._api_url = "https://mainnet.zklighter.elliot.ai"

        logger.info(f"交易机器人初始化完成")
        logger.info(f"现货交易对: {spot_pairs}")
        logger.info(f"期货交易对: {perp_pairs}")
        logger.info(f"间隔时间: {interval}秒")
        logger.info(f"价格偏移量: {price_offset_percent}%")
        logger.info(f"现货订单数量: {spot_quantity}")
        logger.info(f"期货订单数量: {perp_quantity}")

    def _ensure_clients(self):
        """确保API客户端和SignerClient已初始化（在长期运行的事件循环中）"""
        if self._api_client is None or self._signer_client is None:
            import concurrent.futures

            init_future = concurrent.futures.Future()

            def run_event_loop():
                """在单独线程中运行事件循环"""
                # 创建新的事件循环
                loop = asyncio.new_event_loop()
                asyncio.set_event_loop(loop)
                self._loop = loop

                async def init_clients():
                    """在事件循环中初始化ApiClient和SignerClient"""
                    # 初始化ApiClient
                    api_client = ApiClient(self._configuration)
                    order_api = OrderApi(api_client)
                    transaction_api = TransactionApi(api_client)

                    # 初始化SignerClient
                    signer_client = SignerClient(
                        url=self._api_url,
                        account_index=self.account_index,
                        api_private_keys={self.api_key_index: self.api_secret},
                    )

                    return api_client, order_api, transaction_api, signer_client

                # 在事件循环中运行初始化
                try:
                    result = loop.run_until_complete(init_clients())
                    init_future.set_result(result)
                except Exception as e:
                    init_future.set_exception(e)
                    return

                # 保持事件循环运行（在后台）
                try:
                    loop.run_forever()
                except:
                    pass
                finally:
                    try:
                        loop.close()
                    except:
                        pass

            # 在单独线程中启动事件循环
            self._loop_thread = threading.Thread(target=run_event_loop, daemon=True)
            self._loop_thread.start()

            # 等待初始化完成（最多10秒）
            try:
                result = init_future.result(timeout=10)
            except concurrent.futures.TimeoutError:
                raise TimeoutError("API客户端初始化超时")
            except Exception as e:
                raise RuntimeError(f"初始化失败: {e}") from e

            (
                self._api_client,
                self._order_api,
                self._transaction_api,
                self._signer_client,
            ) = result
            logger.info("API客户端和SignerClient初始化成功")

    @property
    def order_api(self):
        """获取OrderApi实例"""
        self._ensure_clients()
        return self._order_api

    @property
    def transaction_api(self):
        """获取TransactionApi实例"""
        self._ensure_clients()
        return self._transaction_api

    @property
    def signer_client(self):
        """获取SignerClient实例"""
        self._ensure_clients()
        return self._signer_client

    def _run_async(self, coro):
        """运行异步函数的辅助方法（使用长期运行的事件循环）"""
        self._ensure_clients()  # 确保事件循环已启动

        if self._loop is None:
            raise RuntimeError("事件循环未初始化")

        # 使用 asyncio.run_coroutine_threadsafe 在事件循环线程中运行
        future = asyncio.run_coroutine_threadsafe(coro, self._loop)
        return future.result(timeout=30)  # 30秒超时

    def _load_market_info(self):
        """在启动时加载所有market信息，建立交易对名称到market_id的映射"""
        try:
            logger.info("正在加载market信息...")

            self._ensure_clients()

            # 调用order_book_details API获取所有markets（不传market_id参数）
            order_book_details = self._run_async(self.order_api.order_book_details())

            if order_book_details:
                # 处理现货markets
                if (
                    hasattr(order_book_details, "spot_order_book_details")
                    and order_book_details.spot_order_book_details
                ):
                    for spot_detail in order_book_details.spot_order_book_details:
                        symbol = spot_detail.symbol
                        market_id = spot_detail.market_id
                        market_type = spot_detail.market_type

                        # 建立映射
                        self.market_id_map[symbol] = market_id
                        self.market_info_map[symbol] = spot_detail

                        logger.debug(
                            f"现货Market: {symbol} -> market_id={market_id}, "
                            f"type={market_type}, status={spot_detail.status}"
                        )

                # 处理期货markets
                if (
                    hasattr(order_book_details, "order_book_details")
                    and order_book_details.order_book_details
                ):
                    for perp_detail in order_book_details.order_book_details:
                        symbol = perp_detail.symbol
                        market_id = perp_detail.market_id
                        market_type = perp_detail.market_type

                        # 建立映射
                        self.market_id_map[symbol] = market_id
                        self.market_info_map[symbol] = perp_detail

                        logger.debug(
                            f"期货Market: {symbol} -> market_id={market_id}, "
                            f"type={market_type}, status={perp_detail.status}"
                        )

                logger.info(f"成功加载 {len(self.market_id_map)} 个markets")

                # 验证配置的交易对是否存在
                all_pairs = self.spot_pairs + self.perp_pairs
                missing_pairs = []
                for pair in all_pairs:
                    if pair not in self.market_id_map:
                        missing_pairs.append(pair)

                if missing_pairs:
                    logger.warning(f"⚠️  以下交易对未找到: {missing_pairs}")
                    logger.warning("⚠️  请检查交易对名称是否正确")
                else:
                    logger.info("所有配置的交易对都已找到")

            else:
                logger.error("无法获取market信息，返回数据为空")

        except Exception as e:
            logger.error(f"加载market信息失败: {e}", exc_info=True)
            logger.warning("⚠️  将使用默认的market_id，可能导致错误")

    def _get_market_id(self, pair: str) -> Optional[int]:
        """根据交易对名称获取market_id"""
        return self.market_id_map.get(pair)

    def _get_market_info(self, pair: str):
        """根据交易对名称获取market信息"""
        return self.market_info_map.get(pair)

    def get_spot_price(self, pair: str) -> Optional[float]:
        """获取现货当前价格"""
        try:
            # 获取market_id
            market_id = self._get_market_id(pair)
            if market_id is None:
                logger.error(f"无法找到交易对 {pair} 的market_id")
                return None

            trades = self._run_async(
                self.order_api.recent_trades(market_id=market_id, limit=1)
            )
            if trades and hasattr(trades, "trades") and len(trades.trades) > 0:
                price = float(trades.trades[0].price)
                logger.debug(f"现货 {pair} 当前价格: {price}")
                return price
            else:
                # 如果无法获取成交价，尝试从订单簿获取
                order_book_details = self._run_async(
                    self.order_api.order_book_details(market_id=market_id)
                )
                if (
                    order_book_details
                    and hasattr(order_book_details, "bids")
                    and order_book_details.bids
                    and len(order_book_details.bids) > 0
                ):
                    price = float(order_book_details.bids[0].price)
                    logger.debug(f"现货 {pair} 当前价格(从订单簿): {price}")
                    return price
            logger.warning(f"无法获取现货 {pair} 的价格")
            return None
        except Exception as e:
            logger.error(f"获取现货 {pair} 价格失败: {e}")
            return None

    def get_perp_price(self, pair: str) -> Optional[float]:
        """获取期货当前价格"""
        try:
            # 获取market_id
            market_id = self._get_market_id(pair)
            if market_id is None:
                logger.error(f"无法找到交易对 {pair} 的market_id")
                return None

            trades = self._run_async(
                self.order_api.recent_trades(market_id=market_id, limit=1)
            )
            if trades and hasattr(trades, "trades") and len(trades.trades) > 0:
                price = float(trades.trades[0].price)
                logger.debug(f"期货 {pair} 当前价格: {price}")
                return price
            else:
                # 如果无法获取成交价，尝试从订单簿获取
                order_book_details = self._run_async(
                    self.order_api.order_book_details(market_id=market_id)
                )
                if (
                    order_book_details
                    and hasattr(order_book_details, "bids")
                    and order_book_details.bids
                    and len(order_book_details.bids) > 0
                ):
                    price = float(order_book_details.bids[0].price)
                    logger.debug(f"期货 {pair} 当前价格(从订单簿): {price}")
                    return price
            logger.warning(f"无法获取期货 {pair} 的价格")
            return None
        except Exception as e:
            logger.error(f"获取期货 {pair} 价格失败: {e}")
            return None

    def place_spot_limit_order(self, pair: str, price: float):
        """下现货限价买单"""
        try:
            # 获取market信息
            market_info = self._get_market_info(pair)
            if not market_info:
                logger.error(f"无法找到交易对 {pair} 的market信息")
                return None

            market_id = market_info.market_id

            # 现货限价单：当前价格 - 价格偏移%
            limit_price = price * (1 - self.price_offset)
            logger.info(
                f"现货 {pair}: 当前价格={price}, 限价={limit_price:.8f} (偏移-{self.price_offset*100}%)"
            )

            # 获取精度信息
            # 从market_info中获取精度，如果没有则使用默认值
            size_decimals = getattr(market_info, "size_decimals", 8)
            price_decimals = getattr(market_info, "price_decimals", 6)

            # 转换为整数（根据精度）
            base_amount = int(self.spot_quantity * (10**size_decimals))
            price_int = int(limit_price * (10**price_decimals))

            logger.debug(
                f"订单参数: market_id={market_id}, base_amount={base_amount} "
                f"(数量={self.spot_quantity}, 精度={size_decimals}), "
                f"price={price_int} (价格={limit_price}, 精度={price_decimals})"
            )

            # 使用SignerClient创建订单
            # 使用递增的client_order_index避免重复
            current_order_index = self.client_order_index
            self.client_order_index += 1

            # 获取nonce和api_key_index
            api_key_index, nonce = self.signer_client.nonce_manager.next_nonce()

            # 使用SignerClient创建订单（异步方法）
            result = self._run_async(
                self.signer_client.create_order(
                    market_index=market_id,
                    client_order_index=current_order_index,
                    base_amount=base_amount,
                    price=price_int,
                    is_ask=False,  # False=买单
                    order_type=SignerClient.ORDER_TYPE_LIMIT,
                    time_in_force=SignerClient.ORDER_TIME_IN_FORCE_GOOD_TILL_TIME,
                    reduce_only=False,
                    trigger_price=0,
                    nonce=nonce,
                    api_key_index=api_key_index,
                )
            )

            if result[2] is not None:  # 如果有错误
                logger.error(f"下单失败: {result[2]}")
                return None

            create_order, api_response, error = result
            if error:
                logger.error(f"下单API调用失败: {error}")
                return None

            logger.info(
                f"✅ 现货限价单已提交: {pair}, "
                f"价格={limit_price:.8f}, 数量={self.spot_quantity}, "
                f"tx_hash={api_response.tx_hash if hasattr(api_response, 'tx_hash') else 'N/A'}"
            )
            return api_response

        except Exception as e:
            logger.error(f"下现货限价单失败 {pair}: {e}", exc_info=True)
            return None

    def place_perp_short_order(self, pair: str, price: float):
        """下期货限价做空单"""
        try:
            # 获取market信息
            market_info = self._get_market_info(pair)
            if not market_info:
                logger.error(f"无法找到交易对 {pair} 的market信息")
                return None

            market_id = market_info.market_id

            # 期货限价单做空：当前价格 + 价格偏移%
            limit_price = price * (1 + self.price_offset)
            logger.info(
                f"期货 {pair}: 当前价格={price}, 限价={limit_price:.8f} (偏移+{self.price_offset*100}%)"
            )

            # 获取精度信息
            size_decimals = getattr(market_info, "size_decimals", 8)
            price_decimals = getattr(market_info, "price_decimals", 6)

            # 转换为整数（根据精度）
            base_amount = int(self.perp_quantity * (10**size_decimals))
            price_int = int(limit_price * (10**price_decimals))

            logger.debug(
                f"订单参数: market_id={market_id}, base_amount={base_amount} "
                f"(数量={self.perp_quantity}, 精度={size_decimals}), "
                f"price={price_int} (价格={limit_price}, 精度={price_decimals})"
            )

            # 使用SignerClient创建订单
            # 使用递增的client_order_index避免重复
            current_order_index = self.client_order_index
            self.client_order_index += 1

            # 获取nonce和api_key_index
            api_key_index, nonce = self.signer_client.nonce_manager.next_nonce()

            # 使用SignerClient创建订单（异步方法）
            result = self._run_async(
                self.signer_client.create_order(
                    market_index=market_id,
                    client_order_index=current_order_index,
                    base_amount=base_amount,
                    price=price_int,
                    is_ask=True,  # True=卖单（做空）
                    order_type=SignerClient.ORDER_TYPE_LIMIT,
                    time_in_force=SignerClient.ORDER_TIME_IN_FORCE_GOOD_TILL_TIME,
                    reduce_only=False,
                    trigger_price=0,
                    nonce=nonce,
                    api_key_index=api_key_index,
                )
            )

            if result[2] is not None:  # 如果有错误
                logger.error(f"下单失败: {result[2]}")
                return None

            create_order, api_response, error = result
            if error:
                logger.error(f"下单API调用失败: {error}")
                return None

            logger.info(
                f"✅ 期货限价做空单已提交: {pair}, "
                f"价格={limit_price:.8f}, 数量={self.perp_quantity}, "
                f"tx_hash={api_response.tx_hash if hasattr(api_response, 'tx_hash') else 'N/A'}"
            )
            return api_response

        except Exception as e:
            logger.error(f"下期货限价做空单失败 {pair}: {e}", exc_info=True)
            return None

    def cancel_all_orders(self):
        """取消所有限价单"""
        try:
            # 使用SignerClient取消所有订单
            # time_in_force: 0=IMMEDIATE (立即取消), 1=SCHEDULED (计划订单), 2=ABORT (中止)
            # 使用0来取消所有立即订单
            time_in_force = SignerClient.CANCEL_ALL_TIF_IMMEDIATE
            # 对于 IMMEDIATE 类型，timestamp_ms 应该为 0（表示立即取消，不需要时间戳）
            timestamp_ms = 0

            logger.info("正在取消所有限价单...")

            # 使用SignerClient取消所有订单（异步方法）
            result = self._run_async(
                self.signer_client.cancel_all_orders(
                    time_in_force=time_in_force, timestamp_ms=timestamp_ms
                )
            )

            if result[2] is not None:  # 如果有错误
                logger.error(f"取消所有订单失败: {result[2]}")
                return

            tx_info, api_response, error = result
            if error:
                logger.error(f"取消订单API调用失败: {error}")
                return

            logger.info(
                f"✅ 所有限价单已取消, "
                f"tx_hash={api_response.tx_hash if hasattr(api_response, 'tx_hash') else 'N/A'}"
            )

        except Exception as e:
            logger.error(f"取消所有订单失败: {e}", exc_info=True)

    def execute_cycle(self):
        """执行一个交易周期"""
        logger.info("=" * 60)
        logger.info("开始新的交易周期")

        # 下现货限价单
        for pair in self.spot_pairs:
            price = self.get_spot_price(pair)
            if price:
                self.place_spot_limit_order(pair, price)
            time.sleep(0.1)  # 短暂延迟，避免请求过快

        # 下期货限价做空单
        for pair in self.perp_pairs:
            price = self.get_perp_price(pair)
            if price:
                self.place_perp_short_order(pair, price)
            time.sleep(0.1)  # 短暂延迟，避免请求过快

        # 立即取消所有限价单
        logger.info("准备取消所有限价单...")
        time.sleep(0.5)  # 短暂延迟确保订单已提交
        self.cancel_all_orders()

        logger.info("交易周期完成")
        logger.info("=" * 60)

    def _schedule_next(self):
        """安排下一次执行"""
        global running
        if running:
            self._timer = threading.Timer(self.interval, self._execute_and_schedule)
            self._timer.daemon = True
            self._timer.start()

    def _execute_and_schedule(self):
        """执行交易周期并安排下一次"""
        global running
        if not running:
            return

        try:
            self.execute_cycle()
        except Exception as e:
            logger.error(f"执行交易周期失败: {e}", exc_info=True)
        finally:
            if running:
                logger.info(f"等待 {self.interval} 秒后执行下一个周期...")
                self._schedule_next()

    def run(self):
        """运行交易机器人（使用定时器）"""
        global running
        logger.info("交易机器人开始运行...")
        # 加载market信息
        self._load_market_info()

        # 初始化定时器
        self._timer = None

        try:
            # 立即执行第一次
            self.execute_cycle()
            # 安排后续执行
            self._schedule_next()

            # 保持主线程运行
            while running:
                time.sleep(1)
        except KeyboardInterrupt:
            logger.info("收到键盘中断信号")
        except Exception as e:
            logger.error(f"运行错误: {e}", exc_info=True)
        finally:
            # 取消定时器
            if self._timer:
                self._timer.cancel()
            logger.info("交易机器人已停止")


def main():
    """主函数"""
    # 注册信号处理器
    signal.signal(signal.SIGINT, signal_handler)
    signal.signal(signal.SIGTERM, signal_handler)

    # 从 .env 文件读取参数
    try:
        API_KEY = os.getenv("API_KEY", "")
        API_SECRET = os.getenv("API_SECRET", "")
        ACCOUNT_INDEX = get_env_int("ACCOUNT_INDEX", 0)
        API_KEY_INDEX = get_env_int("API_KEY_INDEX", 0)
        SPOT_PAIRS = get_env_list("SPOT_PAIRS", "LIT/USDC")
        PERP_PAIRS = get_env_list("PERP_PAIRS", "LIT")
        INTERVAL = get_env_int("INTERVAL", 300)
        PRICE_OFFSET_PERCENT = get_env_float("PRICE_OFFSET_PERCENT", 15.0)
        SPOT_QUANTITY = get_env_float("SPOT_QUANTITY", 20.0)
        PERP_QUANTITY = get_env_float("PERP_QUANTITY", 20.0)
    except Exception as e:
        logger.error(f"读取配置文件失败: {e}")
        logger.error("请检查 .env 文件中的配置")
        logger.error("可以复制 .env.example 为 .env 并填入配置")
        sys.exit(1)

    # 验证API密钥
    if (
        not API_KEY
        or not API_SECRET
        or API_KEY == "your_api_key_here"
        or API_SECRET == "your_api_secret_here"
    ):
        logger.warning("⚠️  警告: 请先在 .env 文件中配置您的API密钥！")
        logger.warning("⚠️  可以复制 .env.example 为 .env 并填入配置")
        logger.warning("⚠️  当前使用的是默认值，脚本可能无法正常工作")

    # 创建并运行交易机器人
    bot = TradingBot(
        api_key=API_KEY,
        api_secret=API_SECRET,
        account_index=ACCOUNT_INDEX,
        api_key_index=API_KEY_INDEX,
        spot_pairs=SPOT_PAIRS,
        perp_pairs=PERP_PAIRS,
        interval=INTERVAL,
        price_offset_percent=PRICE_OFFSET_PERCENT,
        spot_quantity=SPOT_QUANTITY,
        perp_quantity=PERP_QUANTITY,
    )

    bot.run()


if __name__ == "__main__":
    main()
