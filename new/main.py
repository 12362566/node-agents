



if __name__ == "__main__":
    llm = llm()
    anrrange = anrrge()
    nodes = []
    agent = agent(anrrge,llm,nodes)
    agent.async_run("")



    




    @agent.event()
    def all(event,data):
        ...
    @agent.event(type=type1)
    def type(event,data):
        ...