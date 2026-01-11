# Lighter 防仓位丢失补丁


## 功能特性

- ✅ 支持多个现货交易对和期货交易对
- ✅ 可配置间隔时间、价格偏移量百分比
- ✅ 发送现货限价买入：当前价格 - 价格偏移%
- ✅ 发送期货限价做空：当前价格 + 价格偏移%
- ✅ 自动取消所有限价单
- ✅ 循环执行直至脚本停止

## 安装依赖

```bash
pip install -r requirements.txt
```

## 配置说明

1. 复制 `.env.example` 为 `.env`：
   ```bash
   cp .env.example .env
   ```

2. 编辑 `.env` 文件，配置以下参数：
   - `API_KEY`: 您的Lighter API密钥
   - `API_SECRET`: 您的Lighter API密钥
   - `ACCOUNT_INDEX`: 账号序号
   - `API_KEY_INDEX`: API序号
   - `SPOT_PAIRS`: 现货交易对列表（使用逗号分隔），例如 `LIT/USDC`
   - `PERP_PAIRS`: 期货交易对列表（使用逗号分隔），例如 `LIT`
   - `INTERVAL`: 间隔时间（秒），例如 `300` 表示每300秒执行一次
   - `PRICE_OFFSET_PERCENT`: 价格偏移量百分比，例如 `15` 表示 15%
   - `SPOT_QUANTITY`: 现货订单数量
   - `PERP_QUANTITY`: 期货订单数量

## 使用方法

```bash
python trading_bot.py
```

## 交易逻辑

1. **现货限价单**：
   - 获取当前现货价格
   - 计算限价：`当前价格 * (1 - 价格偏移%)`
   - 下买单

2. **期货限价做空单**：
   - 获取当前期货价格
   - 计算限价：`当前价格 * (1 + 价格偏移%)`
   - 下做空单（sell）

3. **取消订单**：
   - 立即取消所有现货和期货的限价单

4. **循环执行**：
   - 等待指定间隔时间
   - 重复上述步骤

## 停止脚本

- 按 `Ctrl+C` 停止脚本
- 脚本会优雅退出，确保所有操作完成


## lighter-python SDK说明

本项目使用 [lighter-python SDK](https://github.com/elliottech/lighter-python)，这是一个基于OpenAPI生成的Python SDK。


