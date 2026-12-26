"""容器内客户端：通过 Unix 套接字使用 Pyro5 连接本任务的服务端，按「插件名.方法」调用该任务已挂载的插件"""
from container.incontainer.container.agent.client import NodeRef as NodeRef, TopicMessage as TopicMessage
