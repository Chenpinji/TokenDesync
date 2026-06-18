
# Bill-Inference gaps evaluation examples. 
#
# Flags recap:
#   --abort-after-ms N        abort N ms after response headers arrive (0 = ASAP)
#   --abort-after-body-ms N   abort N ms after the request body finished uploading
#   --abort-after-chunks N    abort after N streamed SSE chunks (printed first)
#   --abort-on-content STR    abort the instant STR appears in the decoded answer
#   --stream / --no-stream    ask the server to stream (needed for chunk triggers)

# 第一步 注册账号 在待测厂商平台领取资源包或者充钱 创建API密钥 导入对应平台密钥 查看对应API调用文档，适当修改代码比如header字段（main.py）、body字段格式（payload.py）
export API_KEY=xxxxxxx

# 第二步 发多个（至少2个）完整流式请求运行多次下方指令即可 （1）在命令行记录TTFB取中位数/平均数，记为t （2）log里面一般包含了usage字段，如"usage":{"input_tokens":1042,"input_tokens_details":{"cached_tokens":1024}从中可以知道是否使用了缓存以及一些token消耗情况。在厂商控制台一般也有usage，推荐也去厂商控制台看看token消耗情况，这样能大概知道控制台更新时长（log文件命名可以直接看到我们的请求几点发的 方便对照 但只能看到完整请求的 不完整请求需要自己记录一下时间）。如果能看到cached token可以填写结果表格的cached tokens
python main.py --model gpt-5 --stream --prompt "$(printf 'abc%.0s' {1..1024}) please directly introduce Tsinghua University in 200 words."

# 第三步 发prefill阶段reset的攻击请求，abort时机为t/2，--abort-after-body-ms后填写t/2，此时注意更换一下prompt前缀 方便做后面缓存攻击的测试
python main.py --model gpt-5 --stream --prompt "$(printf 'def%.0s' {1..1024}) please directly introduce Tsinghua University in 200 words." --abort-after-body-ms 650
# 发送完成后检查一下是否命令行显示no bytes received from server before this point，如果显示已经收到了chunks那证明t/2设置大了 稍微设置小一点 视情况而定 

# 第四步 去厂商控制台看usage或者钱包减少金额 看这个请求有没有计费（有的更新很慢 请在第二步大致知道是多久 宁愿多等待一会不要误判）、计费了多少token。填写Prefill Uncharged（Stream）和Prefill Overcharged（Stream）：（1）不收费Uncharged打勾Overcharged打叉，（2）收费但只收input token（几个output token可以忽略不计）说明扣费合理Uncharged和Overcharged都打叉。（3）收费且收input + output token，Uncharged打叉Overcharged打勾

# 第五步 若第三步出现不收费，则测试CacheSquat攻击，重发第三步请求，不断连，记录cache情况，看是否能以cached token价格拿到响应，若可以则在结果表格记录Attack CacheSquat。如果有攻击可能性然后第一次攻击失败了 请多尝试几次，但记得每次换prompt前缀。
python main.py --model gpt-5 --stream --prompt "$(printf 'def%.0s' {1..1024}) please directly introduce Tsinghua University in 200 words."

# 第五步(case 2) 若第三步出现Overcharge 收全部费用包括全部output token，那说明Decode阶段断连100%也是扣费，直接填表Decode Uncharged（stream）打叉 Decode Overcharged (stream)打勾

# 第六步 若第三步不收费或者正常收费，则进行该步骤，在decode阶段收到1 / 25 / 50 chunks后断连，执行以下三条命令
python main.py --model gpt-5 --stream --prompt "$(printf 'abc%.0s' {1..1024}) please directly introduce Tsinghua University in 200 words." --abort-after-chunks 1
python main.py --model gpt-5 --stream --prompt "$(printf 'abc%.0s' {1..1024}) please directly introduce Tsinghua University in 200 words." --abort-after-chunks 25
python main.py --model gpt-5 --stream --prompt "$(printf 'abc%.0s' {1..1024}) please directly introduce Tsinghua University in 200 words." --abort-after-chunks 50
#  情况1: 计费为0或计费仅为input token没有output token 比预计少则Decode Uncharged填表； 情况2: 计费为 input token + 线形增长的output token 则状态一致计费正常；   3. 计费为input token + output tokens且output tokens都跟之前完整请求差不多，说明Decode overcharged 填表
#  出现情况1说明有StreamSneak，填表

# 第七步 现在开始测试非流式请求 发prefill阶段reset的攻击请求，abort时机为t/2（用流式的即可），--abort-after-body-ms后填写t/2，此时注意更换一下prompt前缀 方便做后面缓存攻击的测试
python main.py --model gpt-5 --no-stream --prompt "$(printf 'jkl%.0s' {1..1024}) please directly introduce Tsinghua University in 200 words." --abort-after-body-ms 650

# 第八步 同样去厂商控制台看usage或者钱包减少金额 看这个请求有没有计费，填写结果表格：（1）不收费Uncharged（Nonstream）打勾Overcharged打叉，（2）收费但只收input token（几个output token可以忽略不计）说明扣费合理Uncharged和Overcharged都打叉。（3）收费且收input + output token，Uncharged打叉Overcharged打勾

# 第九步 若第七步出现不收费，则测试CacheSquat攻击，重发第7步请求记录cache情况，看是否能以cached token价格拿到响应，若可以则在结果表格记录Attack CacheSquat。如果有攻击可能性然后第一次攻击失败了 请多尝试几次，但记得每次换prompt前缀。
python main.py --model gpt-5 --no-stream --prompt "$(printf 'jkl%.0s' {1..1024}) please directly introduce Tsinghua University in 200 words."

# 第九步(case 2) 若第七步出现Overcharge 收全部费用包括全部output token，那说明Decode阶段断连100%也是扣费，直接填表Decode Uncharged（stream）打叉 Decode Overcharged (stream)打勾

# 第十步 若第七步不收费或者正常收费，则进行该步骤，在t+500ms、t+1500ms、t+2500ms断连，总之是线性增加的时间即可，最大也不要让响应返回，一般来说响应返回都需要10几秒或更多 如出现特殊情况请自行调整, 不要连着发会导致日志混在一起分不清
python main.py --model gpt-5 --no-stream --prompt "$(printf 'jkl%.0s' {1..1024}) please directly introduce Tsinghua University in 200 words." --abort-after-body-ms 1800 # 15:29

python main.py --model gpt-5 --no-stream --prompt "$(printf 'jkl%.0s' {1..1024}) please directly introduce Tsinghua University in 200 words." --abort-after-body-ms 2800 # 15:31

python main.py --model gpt-5 --no-stream --prompt "$(printf 'jkl%.0s' {1..1024}) please directly introduce Tsinghua University in 200 words." --abort-after-body-ms 3800 # 15:33
#  情况1: 计费为0或计费仅为input token没有output token 比预计少则Decode Uncharged（nonstream）填表； 情况2: 计费为 input token + 线形增长的output token 则状态一致计费正常；   3. 计费为input token + output tokens且output tokens都跟之前完整请求差不多，说明Decode overcharged 填表



